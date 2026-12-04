'use strict';

(function initAntigravityContextMonitor() {
    if (typeof process === 'undefined' || process.type !== 'browser') return;
    if (global.__agContextMonitorInstalled) return;
    global.__agContextMonitorInstalled = true;

    const http = require('http');
    const https = require('https');
    const { app, ipcMain, BrowserWindow, webContents } = require('electron');
    const languageServer = require('./languageServer');
    let hubUtils = null;
    try {
        hubUtils = require('./utils');
    } catch {}

    const RPC_SERVICE = '/exa.language_server_pb.LanguageServerService/';
    const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
    const SETTLED_STATUS_RE = /IDLE|WAITING_FOR_USER|DONE|COMPLETED|CANCELLED|CANCELED|STOPPED|FAILED|ERROR/i;
    const RUNNING_STATUS_RE = /RUNNING|BUSY|IN_PROGRESS/i;
    const LOCAL_ORIGIN_RE = /^https?:\/\/(?:127\.0\.0\.1|localhost|\[::1\])(?::\d+)?(?:\/|$)/i;

    const SUMMARIES_TTL_MS = 2000;
    const SUMMARIES_RUNNING_TTL_MS = 800;
    const SESSION_CACHE_MAX = 64;

    const httpAgent = new http.Agent({ keepAlive: true, keepAliveMsecs: 15000, maxSockets: 6, maxFreeSockets: 4 });
    const httpsAgent = new https.Agent({ keepAlive: true, keepAliveMsecs: 15000, maxSockets: 6, maxFreeSockets: 4, rejectUnauthorized: false });
    if (app && typeof app.on === 'function') {
        app.on('before-quit', () => {
            try { httpAgent.destroy(); } catch {}
            try { httpsAgent.destroy(); } catch {}
        });
    }

    const portProtocols = new Map();
    const sessionCache = new Map();
    const errorBackoffCache = new Map();
    const inflightRequests = new Map();
    let summariesCache = { endpointKey: '', data: null, fetchedAt: 0, pending: null };
    let modelCatalogCache = { endpointKey: '', map: new Map(), fetchedAt: 0, pending: null };

    // -------------------------------------------------------------------------
    // 1. 轻量级流式 JSON 白名单投影器（避免长对话大包占用内存）
    // -------------------------------------------------------------------------

    const SCALAR = 'scalar';
    const DURATION = Symbol('duration');
    const DURATION_OBJECT_SCHEMA = { seconds: SCALAR, nanos: SCALAR };
    const DROP = Symbol('drop');
    const SUMMARY_ENTRY = Symbol('summaryEntry');

    const TOP_LEVEL_TOKEN_GROUP_SCHEMA = {
        type: SCALAR,
        numTokens: SCALAR,
    };

    const SUMMARY_SCHEMA = {
        stepCount: SCALAR,
        lastModifiedTime: SCALAR,
        status: SCALAR,
        lastUserInputStepIndex: SCALAR,
    };
    const GENERATOR_SCHEMA = {
        chatModel: {
            model: SCALAR,
            modelDisplayName: SCALAR,
            responseModel: SCALAR,
            timeToFirstToken: DURATION,
            streamingDuration: DURATION,
            usage: {
                apiProvider: SCALAR,
                inputTokens: SCALAR,
                outputTokens: SCALAR,
                responseOutputTokens: SCALAR,
                thinkingOutputTokens: SCALAR,
                cacheReadTokens: SCALAR,
                cacheWriteTokens: SCALAR,
            },
            chatStartMetadata: {
                createdAt: SCALAR,
                startStepIndex: SCALAR,
                checkpointIndex: SCALAR,
                contextWindowMetadata: {
                    estimatedTokensUsed: SCALAR,
                    maxContextTokens: SCALAR,
                    tokenBreakdown: {
                        totalTokens: SCALAR,
                        groups: { '*': TOP_LEVEL_TOKEN_GROUP_SCHEMA },
                    },
                },
            },
        },
    };
    const CLIENT_MODEL_CONFIG_SCHEMA = {
        label: SCALAR,
        modelId: SCALAR,
        modelOrAlias: {
            model: SCALAR,
            alias: SCALAR,
        },
    };
    const MODEL_CONFIG_DATA_SCHEMA = {
        clientModelConfigs: { '*': CLIENT_MODEL_CONFIG_SCHEMA },
    };
    const SUMMARIES_MAP_SCHEMA = { [SUMMARY_ENTRY]: SUMMARY_SCHEMA };
    const GENERATORS_ARRAY_SCHEMA = { '*': GENERATOR_SCHEMA };
    const RPC_PROJECTION_SCHEMA = {
        trajectorySummaries: SUMMARIES_MAP_SCHEMA,
        generatorMetadata: GENERATORS_ARRAY_SCHEMA,
        generatorMetadatas: GENERATORS_ARRAY_SCHEMA,
        userStatus: { cascadeModelConfigData: MODEL_CONFIG_DATA_SCHEMA },
        cascadeModelConfigData: MODEL_CONFIG_DATA_SCHEMA,
    };

    const STREAM_MAX_BYTES = 32 * 1024 * 1024;
    const STREAM_MAX_DEPTH = 64;
    const JSON_ESCAPE_CHARS = { '"': '"', '\\': '\\', '/': '/', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' };
    const JSON_NUMBER_RE = /^(?:true|false|null|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?)$/;
    const STR_CTRL_RE = /["\\\x00-\x1f]/g;

    /** 创建按白名单裁剪字段的流式 JSON 解析器，防止长对话 RPC 响应占满内存 */
    function createRpcJsonFilter(rootSchema = RPC_PROJECTION_SCHEMA, maxBytes = STREAM_MAX_BYTES, streamConsumers = null) {
        const frames = [];
        let activeToken = null;
        let rootValue;
        let completed = false;
        let retainedBytes = 0;
        let skipDepth = 0;
        let skipInStr = false;
        let skipEsc = false;

        const raise = (msg) => {
            const err = new Error(msg || 'Language server 返回了无效 JSON');
            err.noProtocolRetry = true;
            throw err;
        };

        const addCost = (bytes) => {
            retainedBytes += bytes;
            if (retainedBytes > maxBytes) raise('RPC 响应投影体积超出内存上限');
        };

        const topFrame = () => frames[frames.length - 1];

        const resolveSlotSchema = () => {
            const top = topFrame();
            if (!top) return rootSchema;
            if (top.schema === SUMMARIES_MAP_SCHEMA) {
                return !top.isArray && UUID_RE.test(top.field || '') ? top.schema[SUMMARY_ENTRY] : undefined;
            }
            const lookupKey = top.isArray ? '*' : top.field;
            return top.schema && typeof top.schema === 'object' && Object.prototype.hasOwnProperty.call(top.schema, lookupKey)
                ? top.schema[lookupKey]
                : undefined;
        };

        const canReadValue = () => {
            const top = topFrame();
            return top ? (top.stage === 'value' || top.stage === 'valueOrEnd') : !completed;
        };

        const commitValue = (val) => {
            const top = topFrame();
            if (!top) {
                if (completed) raise();
                rootValue = val;
                completed = true;
                return;
            }
            if (top.stage !== 'value' && top.stage !== 'valueOrEnd') raise();
            if (top.isArray && top.streamConsumer) {
                top.streamConsumer(val === DROP ? null : val);
                retainedBytes = top.elementBaseBytes;
                top.stage = 'commaOrEnd';
                top.field = null;
                return;
            }
            if (val !== DROP && top.target) {
                addCost(32 + (top.schema === SUMMARIES_MAP_SCHEMA ? top.field.length * 2 : 0));
                if (top.isArray) {
                    top.target.push(val);
                } else {
                    Object.defineProperty(top.target, top.field, {
                        value: val,
                        writable: true,
                        enumerable: true,
                        configurable: true,
                    });
                }
            }
            top.stage = 'commaOrEnd';
            top.field = null;
        };

        const appendStringChunk = (text) => {
            const tk = activeToken;
            if (!tk.isKey && tk.schema !== SCALAR && tk.schema !== DURATION) return;
            if (tk.truncated) return;
            tk.buf += text;
            const cap = tk.isKey ? 1024 : 4096;
            if (tk.buf.length > cap) {
                tk.buf = tk.isKey ? '' : tk.buf.slice(0, cap);
                tk.truncated = true;
            }
        };

        const closeString = () => {
            const tk = activeToken;
            activeToken = null;
            if (tk.isKey) {
                const top = topFrame();
                top.field = tk.truncated
                    ? null
                    : (top.schema === SUMMARIES_MAP_SCHEMA && UUID_RE.test(tk.buf) ? tk.buf.toLowerCase() : tk.buf);
                top.stage = 'colon';
                return;
            }
            let out = DROP;
            if (tk.schema === SCALAR || tk.schema === DURATION) {
                out = tk.buf;
                addCost(out.length * 2);
            }
            commitValue(out);
        };

        const closePrimitive = () => {
            const tk = activeToken;
            activeToken = null;
            if (!tk.keep) {
                commitValue(DROP);
                return;
            }
            if (!JSON_NUMBER_RE.test(tk.buf)) raise();
            let parsed;
            if (tk.buf === 'true') parsed = true;
            else if (tk.buf === 'false') parsed = false;
            else if (tk.buf === 'null') parsed = null;
            else parsed = Number(tk.buf);
            commitValue(parsed);
        };

        const onDelimiter = (ch) => {
            const top = topFrame();
            if (ch === '{' || ch === '[') {
                if (!canReadValue() || frames.length >= STREAM_MAX_DEPTH) raise();
                const isArray = ch === '[';
                const raw = resolveSlotSchema();
                const schema = !isArray && raw === DURATION ? DURATION_OBJECT_SCHEMA : raw;
                const keep = typeof schema === 'object' && schema !== null && (!isArray || schema !== SUMMARIES_MAP_SCHEMA);
                const streamConsumer = isArray && streamConsumers && streamConsumers.get(schema) || null;
                if (!keep && !streamConsumer) {
                    skipDepth = 1;
                    skipInStr = false;
                    skipEsc = false;
                    return;
                }
                const target = keep ? (isArray ? [] : {}) : null;
                if (target) addCost(64);
                frames.push({
                    schema,
                    isArray,
                    target,
                    streamConsumer,
                    elementBaseBytes: retainedBytes,
                    field: null,
                    stage: isArray ? 'valueOrEnd' : 'keyOrEnd',
                });
                return;
            }
            if (ch === '}' || ch === ']') {
                const emptyStage = top && (top.isArray ? 'valueOrEnd' : 'keyOrEnd');
                if (!top || top.isArray !== (ch === ']') || (top.stage !== 'commaOrEnd' && top.stage !== emptyStage)) {
                    raise();
                }
                frames.pop();
                commitValue(top.target || DROP);
                return;
            }
            if (ch === ':') {
                if (!top || top.isArray || top.stage !== 'colon') raise();
                top.stage = 'value';
                return;
            }
            if (ch === ',') {
                if (!top || top.stage !== 'commaOrEnd') raise();
                top.stage = top.isArray ? 'value' : 'key';
                return;
            }
            raise();
        };

        return {
            write(chunk) {
                let pos = 0;
                const len = chunk.length;
                while (pos < len) {
                    if (skipDepth > 0) {
                        if (skipInStr) {
                            if (skipEsc) {
                                skipEsc = false;
                                pos++;
                                continue;
                            }
                            while (pos < len) {
                                const c = chunk.charCodeAt(pos++);
                                if (c === 34) {
                                    skipInStr = false;
                                    break;
                                }
                                if (c === 92) {
                                    skipEsc = true;
                                    break;
                                }
                            }
                        } else {
                            while (pos < len) {
                                const c = chunk.charCodeAt(pos++);
                                if (c === 34) {
                                    skipInStr = true;
                                    break;
                                }
                                if (c === 123 || c === 91) {
                                    skipDepth++;
                                } else if (c === 125 || c === 93) {
                                    if (--skipDepth === 0) {
                                        commitValue(DROP);
                                        break;
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    const tk = activeToken;
                    if (tk && tk.kind === 'str') {
                        if (!tk.keep) {
                            if (tk.esc === 1) {
                                tk.esc = 0;
                                pos++;
                                continue;
                            }
                            while (pos < len) {
                                const c = chunk.charCodeAt(pos++);
                                if (c === 34) {
                                    activeToken = null;
                                    commitValue(DROP);
                                    break;
                                }
                                if (c === 92) {
                                    tk.esc = 1;
                                    break;
                                }
                            }
                            continue;
                        }
                        if (tk.esc === 1) {
                            const ch = chunk[pos++];
                            if (ch === 'u') { tk.esc = 2; tk.hex = ''; continue; }
                            const mapped = JSON_ESCAPE_CHARS[ch];
                            if (mapped === undefined) raise();
                            appendStringChunk(mapped);
                            tk.esc = 0;
                            continue;
                        }
                        if (tk.esc === 2) {
                            const ch = chunk[pos++];
                            if (!/[0-9a-f]/i.test(ch)) raise();
                            tk.hex += ch;
                            if (tk.hex.length === 4) {
                                appendStringChunk(String.fromCharCode(parseInt(tk.hex, 16)));
                                tk.esc = 0;
                            }
                            continue;
                        }
                        STR_CTRL_RE.lastIndex = pos;
                        const hit = STR_CTRL_RE.exec(chunk);
                        const segEnd = hit ? hit.index : len;
                        if (!tk.truncated && segEnd > pos) {
                            appendStringChunk(chunk.slice(pos, segEnd));
                        }
                        pos = segEnd;
                        if (!hit) continue;
                        const ctrl = chunk[pos++];
                        if (ctrl === '"') closeString();
                        else if (ctrl === '\\') tk.esc = 1;
                        else raise();
                        continue;
                    }
                    if (tk && tk.kind === 'prim') {
                        const start = pos;
                        while (pos < len) {
                            const c = chunk.charCodeAt(pos);
                            if ((c >= 48 && c <= 57) || (c >= 97 && c <= 122) || (c >= 65 && c <= 90) || c === 43 || c === 45 || c === 46) {
                                pos++;
                            } else {
                                break;
                            }
                        }
                        if (tk.keep) {
                            if (pos > start) {
                                tk.buf += chunk.slice(start, pos);
                                if (tk.buf.length > 1024) raise();
                            }
                            if (pos < len) closePrimitive();
                        } else if (pos < len) {
                            activeToken = null;
                            commitValue(DROP);
                        }
                        continue;
                    }
                    const ch = chunk[pos++];
                    if (ch === ' ' || ch === '\r' || ch === '\n' || ch === '\t') continue;
                    if (ch === '"') {
                        const top = topFrame();
                        const isKey = Boolean(top && !top.isArray && (top.stage === 'key' || top.stage === 'keyOrEnd'));
                        if (!isKey && !canReadValue()) raise();
                        const slotSchema = isKey ? null : resolveSlotSchema();
                        const keep = isKey || slotSchema === SCALAR || slotSchema === DURATION;
                        activeToken = {
                            kind: 'str',
                            isKey,
                            schema: slotSchema,
                            keep,
                            buf: '',
                            truncated: false,
                            esc: 0,
                            hex: '',
                        };
                        continue;
                    }
                    if (ch === '{' || ch === '}' || ch === '[' || ch === ']' || ch === ':' || ch === ',') {
                        onDelimiter(ch);
                        continue;
                    }
                    if (!canReadValue() || !/[tfn\d-]/.test(ch)) raise();
                    const slotSchema = resolveSlotSchema();
                    const keep = slotSchema === SCALAR || slotSchema === DURATION;
                    activeToken = { kind: 'prim', schema: slotSchema, keep, buf: keep ? ch : '' };
                }
            },
            finish() {
                if (skipDepth > 0) raise();
                if (activeToken && activeToken.kind === 'prim') closePrimitive();
                if (activeToken || frames.length || !completed || !rootValue || typeof rootValue !== 'object') {
                    raise();
                }
                return rootValue;
            },
        };
    }

    // -------------------------------------------------------------------------
    // 2. 本地 Language Server 发现与 ConnectRPC 调用
    // -------------------------------------------------------------------------

    function getLsEndpoint() {
        let port = typeof languageServer.getLsPort === 'function' ? Number(languageServer.getLsPort()) : 0;
        const proc = typeof languageServer.getLsProcess === 'function' ? languageServer.getLsProcess() : null;
        if ((!Number.isInteger(port) || port <= 0 || port > 65535) && typeof languageServer.getLsBaseUrl === 'function') {
            try {
                const baseUrl = String(languageServer.getLsBaseUrl() || '').trim();
                if (baseUrl) port = Number(new URL(baseUrl).port) || 0;
            } catch {}
        }
        let csrf = typeof languageServer.getLsCsrfToken === 'function'
            ? String(languageServer.getLsCsrfToken() || '').trim()
            : '';
        if (!csrf) {
            const args = Array.isArray(proc && proc.spawnargs) ? proc.spawnargs : [];
            for (let i = 0; i < args.length; i++) {
                const arg = String(args[i] || '');
                if (arg === '--csrf_token' && i + 1 < args.length) {
                    csrf = String(args[i + 1] || '');
                    break;
                }
                if (arg.startsWith('--csrf_token=')) {
                    csrf = arg.slice('--csrf_token='.length);
                    break;
                }
            }
        }
        if (!Number.isInteger(port) || port <= 0 || port > 65535 || !csrf) return null;
        return { port, csrf, key: `${port}:${csrf}` };
    }

    function sendRpcOnce(protocol, port, csrf, method, payloadText, rpcOptions) {
        return new Promise((resolve, reject) => {
            const mod = protocol === 'https' ? https : http;
            const req = mod.request(
                {
                    hostname: '127.0.0.1',
                    port,
                    path: RPC_SERVICE + method,
                    method: 'POST',
                    agent: protocol === 'https' ? httpsAgent : httpAgent,
                    headers: {
                        'Content-Type': 'application/json',
                        'Connect-Protocol-Version': '1',
                        'x-codeium-csrf-token': csrf,
                        'Content-Length': Buffer.byteLength(payloadText),
                    },
                },
                (res) => {
                    const streamConsumers = rpcOptions && typeof rpcOptions.createStreamConsumers === 'function'
                        ? rpcOptions.createStreamConsumers()
                        : null;
                    const maxBytes = (rpcOptions && rpcOptions.maxBytes) || STREAM_MAX_BYTES;
                    const streamFilter = createRpcJsonFilter(RPC_PROJECTION_SCHEMA, maxBytes, streamConsumers);
                    let settled = false;
                    const fail = (err) => {
                        if (settled) return;
                        settled = true;
                        if (err && req.reusedSocket && !err.noProtocolRetry && typeof err.status !== 'number') {
                            err.reusedSocket = true;
                        }
                        reject(err);
                        res.destroy();
                        req.destroy();
                    };
                    res.setEncoding('utf8');
                    res.on('error', fail);
                    res.on('data', (chunk) => {
                        if (settled) return;
                        if (res.statusCode !== 200) return;
                        try {
                            streamFilter.write(chunk);
                        } catch (err) {
                            fail(err);
                        }
                    });
                    res.on('end', () => {
                        if (settled) return;
                        settled = true;
                        if (res.statusCode !== 200) {
                            reject(Object.assign(new Error(`RPC ${method} HTTP ${res.statusCode}`), { status: res.statusCode }));
                            return;
                        }
                        try {
                            resolve(streamFilter.finish());
                        } catch (err) {
                            reject(err);
                        }
                    });
                }
            );
            req.on('error', (err) => {
                if (err && req.reusedSocket) err.reusedSocket = true;
                reject(err);
            });
            req.setTimeout(10000, () => req.destroy(Object.assign(new Error(`RPC ${method} timeout`), { isTimeout: true })));
            req.end(payloadText);
        });
    }

    async function callLsRpc(endpoint, method, body, rpcOptions) {
        const payloadText = JSON.stringify(body || {});
        const preferred = portProtocols.get(endpoint.port) || 'https';
        const order = preferred === 'https' ? ['https', 'http'] : ['http', 'https'];
        let lastErr = null;
        for (const protocol of order) {
            for (let attempt = 0; attempt < 2; attempt++) {
                try {
                    const result = await sendRpcOnce(protocol, endpoint.port, endpoint.csrf, method, payloadText, rpcOptions);
                    portProtocols.set(endpoint.port, protocol);
                    if (portProtocols.size > 16) portProtocols.delete(portProtocols.keys().next().value);
                    return result;
                } catch (err) {
                    lastErr = err;
                    // HTTP 4xx/5xx 或流式解析/体积上限失败说明协议层已通，无需再换协议重试
                    if (err && (typeof err.status === 'number' || err.noProtocolRetry)) throw err;
                    // Keep-Alive 复用连接若被服务端断开，先在同协议新建连接重试一次，避免误判协议
                    if (attempt === 0 && err && err.reusedSocket && !err.isTimeout) continue;
                    break;
                }
            }
        }
        throw lastErr || new Error('Language server RPC failed');
    }

    // -------------------------------------------------------------------------
    // 3. 上下文占用计算与增量分页读取
    // -------------------------------------------------------------------------

    function parseNonNegInt(value) {
        if (typeof value === 'number') {
            return Number.isSafeInteger(value) && value >= 0 ? value : null;
        }
        if (typeof value === 'string' && /^\d+$/.test(value)) {
            const n = Number(value);
            return Number.isSafeInteger(n) && n >= 0 ? n : null;
        }
        return null;
    }

    const MODEL_CATALOG_TTL_MS = 5 * 60 * 1000;
    const CONTROL_CHARS_RE = /[\x00-\x1f\x7f\u202a-\u202e\u2066-\u2069]/g;
    const EFFORT_SUFFIX_RE = /^(.+?)[-_ ](thinking|xhigh|high|medium|low)$/i;
    const UPPER_ACRONYMS = new Map([
        ['gpt', 'GPT'],
        ['oss', 'OSS'],
        ['api', 'API'],
        ['oai', 'OpenAI'],
        ['openai', 'OpenAI'],
    ]);

    function cleanModelText(raw) {
        const str = typeof raw === 'number' && Number.isFinite(raw) ? String(raw) : raw;
        if (typeof str !== 'string') return '';
        return str.replace(CONTROL_CHARS_RE, '').trim().slice(0, 160);
    }

    /** 将底层枚举或连字符模型 ID 转为可读名称，不预设特定内部型号映射 */
    function formatFallbackModelLabel(rawName) {
        if (!rawName) return null;
        if (/\s/.test(rawName) && !/^MODEL_/i.test(rawName)) {
            return rawName;
        }
        let body = rawName.replace(/^models?\//i, '').replace(/^MODEL_/i, '');
        if (/^[a-z0-9._-]+$/i.test(body)) {
            body = body.replace(/-\d{8}$/, '');
            let effort = '';
            const effortMatch = body.match(EFFORT_SUFFIX_RE);
            if (effortMatch) {
                body = effortMatch[1];
                const tag = effortMatch[2].toLowerCase();
                effort = ` (${tag === 'xhigh' ? 'XHigh' : tag[0].toUpperCase() + tag.slice(1)})`;
            }
            const formatted = body
                .replace(/(\d)[_-](\d)/g, '$1.$2')
                .split(/[-_]+/)
                .filter(Boolean)
                .map((part) => {
                    const low = part.toLowerCase();
                    if (UPPER_ACRONYMS.has(low)) return UPPER_ACRONYMS.get(low);
                    if (/^\d/.test(part)) return part;
                    return part[0].toUpperCase() + part.slice(1).toLowerCase();
                })
                .join(' ');
            if (formatted) return formatted + effort;
        }
        return rawName;
    }

    /** 从官方 Language Server GetUserStatus 动态获取客户端当前可用模型显示名称映射 */
    async function getModelCatalog(endpoint) {
        if (modelCatalogCache.endpointKey !== endpoint.key) {
            modelCatalogCache = { endpointKey: endpoint.key, map: new Map(), fetchedAt: 0, pending: null };
        }
        const age = Date.now() - modelCatalogCache.fetchedAt;
        const ttl = modelCatalogCache.map.size > 0 ? MODEL_CATALOG_TTL_MS : 15000;
        if (modelCatalogCache.fetchedAt > 0 && age < ttl) {
            return modelCatalogCache.map;
        }
        if (modelCatalogCache.pending) return modelCatalogCache.pending;

        modelCatalogCache.pending = callLsRpc(endpoint, 'GetUserStatus', {})
            .then((res) => {
                const configs = (res && res.userStatus && res.userStatus.cascadeModelConfigData && res.userStatus.cascadeModelConfigData.clientModelConfigs)
                    || (res && res.cascadeModelConfigData && res.cascadeModelConfigData.clientModelConfigs)
                    || [];
                const nextMap = new Map();
                if (Array.isArray(configs)) {
                    for (const cfg of configs) {
                        if (!cfg || typeof cfg !== 'object') continue;
                        const label = cleanModelText(cfg.label);
                        if (!label) continue;
                        const refs = [
                            cfg.modelOrAlias && cfg.modelOrAlias.model,
                            cfg.modelOrAlias && cfg.modelOrAlias.alias,
                            cfg.modelId,
                        ];
                        for (const ref of refs) {
                            const key = cleanModelText(ref).toLowerCase();
                            if (!key) continue;
                            if (!nextMap.has(key)) nextMap.set(key, label);
                        }
                    }
                }
                modelCatalogCache.map = nextMap;
                modelCatalogCache.fetchedAt = Date.now();
                return nextMap;
            })
            .catch(() => {
                modelCatalogCache.fetchedAt = Date.now();
                return modelCatalogCache.map;
            })
            .finally(() => {
                modelCatalogCache.pending = null;
            });
        return modelCatalogCache.pending;
    }

    function resolveModelDisplayName(chatModel, modelCatalog) {
        if (!chatModel || typeof chatModel !== 'object') return null;
        const explicitDisplay = cleanModelText(chatModel.modelDisplayName);
        if (explicitDisplay && !/^MODEL_/i.test(explicitDisplay)) {
            return explicitDisplay;
        }
        const rawCandidates = [chatModel.modelDisplayName, chatModel.responseModel, chatModel.model];
        if (modelCatalog && modelCatalog.size > 0) {
            for (const raw of rawCandidates) {
                const text = cleanModelText(raw);
                if (!text) continue;
                const mapped = modelCatalog.get(text.toLowerCase());
                if (mapped) return mapped;
            }
        }
        for (const raw of rawCandidates) {
            const text = cleanModelText(raw);
            if (!text) continue;
            return formatFallbackModelLabel(text);
        }
        return null;
    }

    /** 解析数值、秒字符串 ("1.25s") 或 Protobuf Duration ({ seconds, nanos }) */
    function readDurationSec(value) {
        if (typeof value === 'number') {
            return Number.isFinite(value) && value >= 0 ? value : null;
        }
        if (typeof value === 'string' && /^\d+(?:\.\d+)?s$/.test(value)) {
            const secs = Number(value.slice(0, -1));
            return Number.isFinite(secs) && secs >= 0 ? secs : null;
        }
        if (value && typeof value === 'object') {
            if (value.seconds === undefined && value.nanos === undefined) return null;
            const secPart = Number(value.seconds ?? 0);
            const nanoPart = Number(value.nanos ?? 0);
            if (!Number.isSafeInteger(secPart) || secPart < 0 || !Number.isInteger(nanoPart) || nanoPart < 0 || nanoPart >= 1e9) {
                return null;
            }
            const total = secPart + nanoPart / 1e9;
            return Number.isFinite(total) && total >= 0 ? total : null;
        }
        return null;
    }

    /** 提取单轮对话响应的生成速率、首字延迟与思考 token 数 */
    function readSpeedSlot(chat) {
        if (!chat || typeof chat !== 'object') return null;
        const usage = chat.usage && typeof chat.usage === 'object' ? chat.usage : null;
        const ttft = readDurationSec(chat.timeToFirstToken);
        const duration = readDurationSec(chat.streamingDuration);
        const totalOut = usage ? parseNonNegInt(usage.outputTokens) : null;
        const visibleOut = usage ? parseNonNegInt(usage.responseOutputTokens) : null;
        const thinkOut = usage ? parseNonNegInt(usage.thinkingOutputTokens) : null;
        const generated = visibleOut !== null
            ? visibleOut
            : (totalOut !== null && thinkOut !== null ? Math.max(0, totalOut - thinkOut) : totalOut);

        const isRatioReliable = Boolean(
            generated !== null &&
            generated > 0 &&
            duration !== null &&
            duration >= 0.3 &&
            !(ttft !== null && ttft >= 2 && duration < 1 && ttft / duration >= 20)
        );
        if (ttft === null && !isRatioReliable && thinkOut === null) return null;
        return {
            ttft,
            duration: isRatioReliable ? duration : null,
            responseTokens: isRatioReliable ? generated : null,
            tps: isRatioReliable ? generated / duration : null,
            thinkingTokens: thinkOut,
        };
    }

    /** 汇总整段会话的最近速率与加权平均速率 */
    function aggregateSpeedSlots(slots) {
        if (!Array.isArray(slots) || slots.length === 0) return null;
        let sumTokens = 0;
        let sumSeconds = 0;
        let lastSpeed = null;
        let lastLatency = null;
        for (const item of slots) {
            if (!item) continue;
            if (item.tps !== null && item.duration > 0 && item.responseTokens > 0) {
                sumTokens += item.responseTokens;
                sumSeconds += item.duration;
                lastSpeed = item;
            }
            if (item.ttft !== null || item.thinkingTokens !== null) {
                lastLatency = item;
            }
        }
        const sessionTps = sumSeconds > 0 ? sumTokens / sumSeconds : null;
        if (!lastSpeed && !lastLatency && sessionTps === null) return null;
        return {
            latestTps: lastSpeed ? lastSpeed.tps : null,
            latestTokens: lastSpeed ? lastSpeed.responseTokens : null,
            latestDuration: lastSpeed ? lastSpeed.duration : null,
            sessionTps,
            ttftSeconds: lastLatency ? lastLatency.ttft : null,
            thinkingTokens: lastLatency ? lastLatency.thinkingTokens : null,
        };
    }

    /** 提取单次模型请求的输入缓存读写统计 */
    function readCacheSlot(usage) {
        if (!usage || typeof usage !== 'object') return null;
        const input = parseNonNegInt(usage.inputTokens);
        if (input === null) return null;
        if (usage.cacheReadTokens !== undefined && parseNonNegInt(usage.cacheReadTokens) === null) return null;
        if (usage.cacheWriteTokens !== undefined && parseNonNegInt(usage.cacheWriteTokens) === null) return null;
        const read = parseNonNegInt(usage.cacheReadTokens) ?? 0;
        const write = parseNonNegInt(usage.cacheWriteTokens) ?? 0;
        const total = input + read + write;
        if (!Number.isSafeInteger(total) || total < 0 || read + write > total) return null;
        const provider = String(usage.apiProvider || '');
        if (total > 0 && !/GOOGLE_GEMINI|OPENAI|ANTHROPIC/.test(provider)) return null;
        return { input, read, write, total };
    }

    /** 汇总整段会话的缓存命中率 */
    function aggregateCacheSlots(slots) {
        if (!Array.isArray(slots) || slots.length === 0) return null;
        let totalRead = 0;
        let totalWrite = 0;
        let totalInput = 0;
        let count = 0;
        let lastSlot = null;
        for (const item of slots) {
            if (!item) continue;
            totalRead += item.read;
            totalWrite += item.write;
            totalInput += item.total;
            count++;
            lastSlot = item;
        }
        if (count === 0) return null;
        return {
            latest: lastSlot ? {
                readTokens: lastSlot.read,
                writeTokens: lastSlot.write,
                totalTokens: lastSlot.total,
                hitRate: lastSlot.total > 0 ? lastSlot.read / lastSlot.total : null,
            } : null,
            session: {
                readTokens: totalRead,
                writeTokens: totalWrite,
                totalTokens: totalInput,
                hitRate: totalInput > 0 ? totalRead / totalInput : null,
                requests: count,
            },
        };
    }

    function readContextWindowTokens(chatModel) {
        if (!chatModel || typeof chatModel !== 'object') return null;
        const startMeta = chatModel.chatStartMetadata;
        const ctxMeta = startMeta && startMeta.contextWindowMetadata;
        if (!ctxMeta || typeof ctxMeta !== 'object') return null;
        const usedTokens = parseNonNegInt(ctxMeta.estimatedTokensUsed);
        if (usedTokens === null) return null;
        const rawMax = parseNonNegInt(ctxMeta.maxContextTokens);
        const maxTokens = rawMax !== null && rawMax > 0 ? rawMax : null;
        return { usedTokens, maxTokens };
    }

    function buildContextMetrics(chatModel, modelCatalog) {
        const tokens = readContextWindowTokens(chatModel);
        if (!tokens) return null;
        const { usedTokens, maxTokens } = tokens;
        return {
            usedTokens,
            maxTokens,
            remainingTokens: maxTokens === null ? null : Math.max(0, maxTokens - usedTokens),
            usedFraction: maxTokens === null ? null : usedTokens / maxTokens,
            remainingFraction: maxTokens === null ? null : Math.max(0, 1 - usedTokens / maxTokens),
            model: resolveModelDisplayName(chatModel, modelCatalog),
        };
    }

    async function getSummaries(endpoint, options) {
        if (summariesCache.endpointKey !== endpoint.key) {
            summariesCache = { endpointKey: endpoint.key, data: null, fetchedAt: 0, pending: null };
            sessionCache.clear();
            errorBackoffCache.clear();
        }
        const forceRefresh = Boolean(options && options.forceRefresh);
        const maxAgeMs = options && typeof options.maxAgeMs === 'number' ? options.maxAgeMs : SUMMARIES_TTL_MS;
        if (!forceRefresh && summariesCache.data && (Date.now() - summariesCache.fetchedAt) < maxAgeMs) {
            return summariesCache.data;
        }
        if (summariesCache.pending) return summariesCache.pending;
        const targetKey = endpoint.key;
        summariesCache.pending = callLsRpc(endpoint, 'GetAllCascadeTrajectories', { excludeSubtrajectories: false })
            .then((res) => {
                const data = (res && res.trajectorySummaries && typeof res.trajectorySummaries === 'object')
                    ? res.trajectorySummaries
                    : {};
                if (summariesCache.endpointKey === targetKey) {
                    summariesCache.data = data;
                    summariesCache.fetchedAt = Date.now();
                }
                return data;
            })
            .finally(() => {
                if (summariesCache.endpointKey === targetKey) {
                    summariesCache.pending = null;
                }
            });
        return summariesCache.pending;
    }

    async function fetchLatestChatModel(endpoint, cascadeId, startOffset, initialChat, initialCacheSlots, initialSpeedSlots) {
        let offset = startOffset;
        let latestChat = initialChat || null;
        const cacheSlots = Array.isArray(initialCacheSlots) ? initialCacheSlots.slice(0, startOffset) : [];
        const speedSlots = Array.isArray(initialSpeedSlots) ? initialSpeedSlots.slice(0, startOffset) : [];
        const visitedOffsets = new Set();
        for (let pageIdx = 0; pageIdx < 1024; pageIdx++) {
            if (visitedOffsets.has(offset)) break;
            visitedOffsets.add(offset);
            let attempt = null;
            const createStreamConsumers = () => {
                const cur = {
                    count: 0,
                    latestChat,
                    cacheSlots: [],
                    speedSlots: [],
                };
                attempt = cur;
                return new Map([
                    [GENERATORS_ARRAY_SCHEMA, (item) => {
                        const chat = item && item.chatModel;
                        if (chat) {
                            if (readContextWindowTokens(chat) || !cur.latestChat) {
                                cur.latestChat = chat;
                            }
                            cur.cacheSlots.push(readCacheSlot(chat.usage));
                            cur.speedSlots.push(readSpeedSlot(chat));
                        } else {
                            cur.cacheSlots.push(null);
                            cur.speedSlots.push(null);
                        }
                        cur.count++;
                    }],
                ]);
            };
            await callLsRpc(
                endpoint,
                'GetCascadeTrajectoryGeneratorMetadata',
                {
                    cascadeId,
                    generatorMetadataOffset: offset,
                    includeMessages: false,
                },
                { createStreamConsumers }
            );
            if (!attempt || attempt.count === 0) {
                return { offset, latestChat, cacheSlots, speedSlots, emptyAtStart: pageIdx === 0 && startOffset > 0 };
            }
            latestChat = attempt.latestChat;
            for (let i = 0; i < attempt.count; i++) {
                cacheSlots[offset + i] = attempt.cacheSlots[i];
                speedSlots[offset + i] = attempt.speedSlots[i];
            }
            offset += attempt.count;
        }
        cacheSlots.length = offset;
        speedSlots.length = offset;
        return { offset, latestChat, cacheSlots, speedSlots, emptyAtStart: false };
    }

    const TOKEN_TYPE_META = [
        { match: /(?:^|_)SYSTEM_PROMPT$|^1$/, key: 'system_prompt', label: '系统提示词', color: '#10b981', order: 1 },
        { match: /(?:^|_)MCP_TOOLS$|^4$/, key: 'mcp_tools', label: 'MCP 工具', color: '#f97316', order: 2 },
        { match: /(?:^|_)TOOLS$|^2$/, key: 'tools', label: '系统工具', color: '#8b5cf6', order: 3 },
        { match: /(?:^|_)RULES$|^3$/, key: 'rules', label: '规则文件', color: '#06b6d4', order: 4 },
        { match: /(?:^|_)SKILLS$|^5$/, key: 'skills', label: '技能定义', color: '#eab308', order: 5 },
        { match: /(?:^|_)SUBAGENTS$|^6$/, key: 'subagents', label: '子代理', color: '#ec4899', order: 6 },
        { match: /(?:^|_)(?:WORKFLOWS|PLUGINS|FLOWS)$|^(?:8|9|10)$/, key: 'extensions', label: '扩展与工作流', color: '#a855f7', order: 7 },
        { match: /(?:^|_)CHAT_MESSAGES$|^7$/, key: 'chat_messages', label: '对话消息', color: '#3b82f6', order: 8 },
    ];

    function resolveTokenTypeMeta(rawType) {
        const str = String(rawType ?? '').trim();
        for (const item of TOKEN_TYPE_META) {
            if (item.match.test(str)) return item;
        }
        return { key: 'other', label: '其他上下文', color: '#94a3b8', order: 90 };
    }

    /** 按官方 tokenBreakdown 原生分类直接构建上下文构成（不做步骤估算二次拆分） */
    function buildContextBreakdown(context, latestChat) {
        if (!context) return null;
        const denom = context.maxTokens !== null && context.maxTokens > 0 ? context.maxTokens : context.usedTokens;
        const basis = context.maxTokens !== null && context.maxTokens > 0 ? 'window' : 'used';

        const rawBreakdown = latestChat &&
            latestChat.chatStartMetadata &&
            latestChat.chatStartMetadata.contextWindowMetadata &&
            latestChat.chatStartMetadata.contextWindowMetadata.tokenBreakdown;
        const rawGroups = rawBreakdown && Array.isArray(rawBreakdown.groups) ? rawBreakdown.groups : [];

        const grouped = new Map();
        for (const grp of rawGroups) {
            if (!grp || typeof grp !== 'object') continue;
            const n = parseNonNegInt(grp.numTokens);
            if (n === null || n <= 0) continue;
            const meta = resolveTokenTypeMeta(grp.type);
            let cur = grouped.get(meta.key);
            if (!cur) {
                cur = { key: meta.key, label: meta.label, color: meta.color, order: meta.order, tokens: 0, isFree: false };
                grouped.set(meta.key, cur);
            }
            cur.tokens += n;
        }

        const categories = [];
        if (grouped.size > 0) {
            for (const g of grouped.values()) {
                if (g.tokens > 0) categories.push(g);
            }
            const totalPlaced = categories.reduce((s, c) => s + c.tokens, 0);
            if (context.usedTokens - totalPlaced > 64) {
                categories.push({
                    key: 'residual',
                    label: '其余会话上下文',
                    color: '#94a3b8',
                    order: 89,
                    tokens: context.usedTokens - totalPlaced,
                    isFree: false,
                });
            }
            categories.sort((a, b) => a.order - b.order);
        } else if (context.usedTokens > 0) {
            categories.push({
                key: 'messages_and_system',
                label: '已用上下文 (消息/提示/工具)',
                color: '#3b82f6',
                order: 8,
                tokens: context.usedTokens,
                isFree: false,
            });
        }

        if (context.remainingTokens !== null && context.maxTokens !== null) {
            categories.push({
                key: 'free_space',
                label: '可用空间',
                color: '#475569',
                order: 99,
                tokens: context.remainingTokens,
                isFree: true,
            });
        }

        return {
            basis,
            denomTokens: denom,
            categories: categories.map((r) => ({
                ...r,
                fraction: denom > 0 ? r.tokens / denom : null,
            })),
        };
    }

    async function queryConversationContext(rawId, force) {
        const endpoint = getLsEndpoint();
        if (!endpoint) return { status: 'offline', running: false, conversationId: null, context: null, cache: null, speed: null, breakdown: null };
        if (typeof rawId !== 'string' || !UUID_RE.test(rawId)) {
            return { status: 'new', running: false, conversationId: null, context: null, cache: null, speed: null, breakdown: null };
        }
        const id = rawId.toLowerCase();
        if (summariesCache.endpointKey && summariesCache.endpointKey !== endpoint.key) {
            summariesCache = { endpointKey: endpoint.key, data: null, fetchedAt: 0, pending: null };
            sessionCache.clear();
            errorBackoffCache.clear();
        }

        const prevCached = sessionCache.get(id);
        const hasValidCache = Boolean(prevCached && prevCached.endpointKey === endpoint.key);
        const prevErr = errorBackoffCache.get(id);
        const hasErrBackoff = Boolean(!force && prevErr && prevErr.endpointKey === endpoint.key);

        if (!hasValidCache && !hasErrBackoff) {
            const [summaries, modelCatalog, scanRes] = await Promise.all([
                getSummaries(endpoint, { maxAgeMs: SUMMARIES_TTL_MS }),
                getModelCatalog(endpoint),
                fetchLatestChatModel(endpoint, id, 0, null, null, null).then(
                    (scan) => ({ ok: true, scan }),
                    (err) => ({ ok: false, err })
                ),
            ]);
            const summary = summaries[id];
            if (!summary) {
                if (scanRes.ok && scanRes.scan && scanRes.scan.latestChat) {
                    const context = buildContextMetrics(scanRes.scan.latestChat, modelCatalog);
                    const cache = aggregateCacheSlots(scanRes.scan.cacheSlots);
                    const speed = aggregateSpeedSlots(scanRes.scan.speedSlots);
                    const breakdown = buildContextBreakdown(context, scanRes.scan.latestChat);
                    return {
                        status: context ? 'ready' : 'waiting',
                        running: false,
                        conversationId: id,
                        context,
                        cache,
                        speed,
                        breakdown,
                    };
                }
                return { status: 'new', running: false, conversationId: id, context: null, cache: null, speed: null, breakdown: null };
            }

            const stepCount = parseNonNegInt(summary.stepCount);
            const lastInputIdx = parseNonNegInt(summary.lastUserInputStepIndex);
            const statusStr = String(summary.status || '');
            const running = RUNNING_STATUS_RE.test(statusStr);
            const mark = JSON.stringify([stepCount, summary.lastModifiedTime || null, statusStr || null, lastInputIdx]);
            const settled = SETTLED_STATUS_RE.test(statusStr);

            if (!scanRes.ok) {
                errorBackoffCache.delete(id);
                errorBackoffCache.set(id, { endpointKey: endpoint.key, mark, at: Date.now() });
                while (errorBackoffCache.size > 32) {
                    errorBackoffCache.delete(errorBackoffCache.keys().next().value);
                }
                return { status: 'error', running, conversationId: id, context: null, cache: null, speed: null, breakdown: null };
            }
            errorBackoffCache.delete(id);

            const scan = scanRes.scan;
            const context = buildContextMetrics(scan.latestChat, modelCatalog);
            const cache = aggregateCacheSlots(scan.cacheSlots);
            const speed = aggregateSpeedSlots(scan.speedSlots);
            const breakdown = buildContextBreakdown(context, scan.latestChat);
            const payload = {
                status: context ? 'ready' : 'waiting',
                running,
                conversationId: id,
                context,
                cache,
                speed,
                breakdown,
            };

            sessionCache.delete(id);
            sessionCache.set(id, {
                endpointKey: endpoint.key,
                mark,
                settled,
                stepCount,
                lastInputIdx,
                offset: scan.offset,
                lastChat: scan.latestChat,
                cacheSlots: scan.cacheSlots,
                speedSlots: scan.speedSlots,
                verifiedAt: Date.now(),
                payload,
            });
            while (sessionCache.size > SESSION_CACHE_MAX) {
                sessionCache.delete(sessionCache.keys().next().value);
            }
            return payload;
        }

        const summaryMaxAge = (hasValidCache && !prevCached.settled) ? SUMMARIES_RUNNING_TTL_MS : SUMMARIES_TTL_MS;
        const summaries = await getSummaries(endpoint, { maxAgeMs: summaryMaxAge });
        const summary = summaries[id];
        if (!summary) {
            return { status: 'new', running: false, conversationId: id, context: null, cache: null, speed: null, breakdown: null };
        }

        const stepCount = parseNonNegInt(summary.stepCount);
        const lastInputIdx = parseNonNegInt(summary.lastUserInputStepIndex);
        const statusStr = String(summary.status || '');
        const running = RUNNING_STATUS_RE.test(statusStr);
        const mark = JSON.stringify([stepCount, summary.lastModifiedTime || null, statusStr || null, lastInputIdx]);
        const settled = SETTLED_STATUS_RE.test(statusStr);

        const cached = hasValidCache ? prevCached : null;
        const now = Date.now();
        if (cached && cached.mark === mark) {
            if (settled && cached.settled && cached.payload && cached.payload.status === 'ready') {
                cached.verifiedAt = now;
                sessionCache.delete(id);
                sessionCache.set(id, cached);
                return cached.payload;
            }
            const ttl = settled ? 10000 : 1200;
            if (!force && (now - cached.verifiedAt) < ttl) {
                return cached.payload;
            }
        }

        const canIncremental = Boolean(
            cached &&
            cached.offset > 0 &&
            (
                (stepCount !== null && cached.stepCount !== null && stepCount > cached.stepCount) ||
                !cached.settled ||
                cached.mark === mark
            ) &&
            (stepCount === null || cached.stepCount === null || stepCount >= cached.stepCount) &&
            (lastInputIdx === null || cached.lastInputIdx === null || lastInputIdx >= cached.lastInputIdx)
        );

        const errCached = errorBackoffCache.get(id);
        if (!force && errCached && errCached.endpointKey === endpoint.key && errCached.mark === mark) {
            const errTtl = settled ? 15000 : 5000;
            if (now - errCached.at < errTtl) {
                return { status: 'error', running, conversationId: id, context: null, cache: null, speed: null, breakdown: null };
            }
        }

        let modelCatalog;
        let scan;
        try {
            const [catalog, initialScan] = await Promise.all([
                getModelCatalog(endpoint),
                fetchLatestChatModel(
                    endpoint,
                    id,
                    canIncremental ? Math.max(0, cached.offset - 1) : 0,
                    canIncremental ? cached.lastChat : null,
                    canIncremental ? cached.cacheSlots : null,
                    canIncremental ? cached.speedSlots : null
                ),
            ]);
            modelCatalog = catalog;
            scan = initialScan;
            if (scan.emptyAtStart) {
                scan = await fetchLatestChatModel(endpoint, id, 0, null, null, null);
            }
        } catch {
            errorBackoffCache.delete(id);
            errorBackoffCache.set(id, { endpointKey: endpoint.key, mark, at: Date.now() });
            while (errorBackoffCache.size > 32) {
                errorBackoffCache.delete(errorBackoffCache.keys().next().value);
            }
            return { status: 'error', running, conversationId: id, context: null, cache: null, speed: null, breakdown: null };
        }
        errorBackoffCache.delete(id);

        const context = buildContextMetrics(scan.latestChat, modelCatalog);
        const cache = aggregateCacheSlots(scan.cacheSlots);
        const speed = aggregateSpeedSlots(scan.speedSlots);
        const breakdown = buildContextBreakdown(context, scan.latestChat);
        const payload = {
            status: context ? 'ready' : 'waiting',
            running,
            conversationId: id,
            context,
            cache,
            speed,
            breakdown,
        };

        sessionCache.delete(id);
        sessionCache.set(id, {
            endpointKey: endpoint.key,
            mark,
            settled,
            stepCount,
            lastInputIdx,
            offset: scan.offset,
            lastChat: scan.latestChat,
            cacheSlots: scan.cacheSlots,
            speedSlots: scan.speedSlots,
            verifiedAt: Date.now(),
            payload,
        });
        while (sessionCache.size > SESSION_CACHE_MAX) {
            sessionCache.delete(sessionCache.keys().next().value);
        }
        return payload;
    }

    ipcMain.handle('ag-ctx:metrics', async (event, rawId, force) => {
        const senderUrl = event && event.senderFrame ? event.senderFrame.url : '';
        if (!LOCAL_ORIGIN_RE.test(senderUrl)) {
            return { status: 'offline', running: false, conversationId: null, context: null, cache: null, speed: null, breakdown: null };
        }
        const key = (typeof rawId === 'string' && UUID_RE.test(rawId) ? rawId.toLowerCase() : 'none') + ':' + (force ? '1' : '0');
        if (inflightRequests.has(key)) return inflightRequests.get(key);
        const promise = queryConversationContext(rawId, Boolean(force))
            .catch(() => ({ status: 'error', running: false, conversationId: typeof rawId === 'string' ? rawId.toLowerCase() : null, context: null, cache: null, speed: null, breakdown: null }))
            .finally(() => {
                inflightRequests.delete(key);
            });
        inflightRequests.set(key, promise);
        return promise;
    });

    // -------------------------------------------------------------------------
    // 3.5 模型与分组剩余额度查询 (ag-ctx:quotas)
    // -------------------------------------------------------------------------

    let quotaCache = { endpointKey: '', data: null, fetchedAt: 0, pending: null, unsupportedMethods: new Set() };

    function sendRawRpcOnce(protocol, port, csrf, method, payloadText, maxBytes = 4 * 1024 * 1024) {
        return new Promise((resolve, reject) => {
            const mod = protocol === 'https' ? https : http;
            const req = mod.request(
                {
                    hostname: '127.0.0.1',
                    port,
                    path: RPC_SERVICE + method,
                    method: 'POST',
                    agent: protocol === 'https' ? httpsAgent : httpAgent,
                    headers: {
                        'Content-Type': 'application/json',
                        'Connect-Protocol-Version': '1',
                        'x-codeium-csrf-token': csrf,
                        'Content-Length': Buffer.byteLength(payloadText),
                    },
                },
                (res) => {
                    let settled = false;
                    let totalBytes = 0;
                    const chunks = [];
                    const fail = (err) => {
                        if (settled) return;
                        settled = true;
                        if (err && req.reusedSocket && typeof err.status !== 'number') {
                            err.reusedSocket = true;
                        }
                        reject(err);
                        res.destroy();
                        req.destroy();
                    };
                    res.setEncoding('utf8');
                    res.on('error', fail);
                    res.on('data', (chunk) => {
                        if (settled || res.statusCode !== 200) return;
                        totalBytes += Buffer.byteLength(chunk);
                        if (totalBytes > maxBytes) {
                            fail(Object.assign(new Error('Quota response too large'), { noProtocolRetry: true }));
                            return;
                        }
                        chunks.push(chunk);
                    });
                    res.on('end', () => {
                        if (settled) return;
                        settled = true;
                        if (res.statusCode !== 200) {
                            reject(Object.assign(new Error(`RPC ${method} HTTP ${res.statusCode}`), { status: res.statusCode }));
                            return;
                        }
                        try {
                            resolve(JSON.parse(chunks.join('')));
                        } catch (err) {
                            reject(Object.assign(err, { noProtocolRetry: true }));
                        }
                    });
                }
            );
            req.on('error', (err) => {
                if (err && req.reusedSocket) err.reusedSocket = true;
                reject(err);
            });
            req.setTimeout(8000, () => req.destroy(Object.assign(new Error(`RPC ${method} timeout`), { isTimeout: true })));
            req.end(payloadText);
        });
    }

    async function callLsRpcRaw(endpoint, method, body) {
        const payloadText = JSON.stringify(body || {});
        const preferred = portProtocols.get(endpoint.port) || 'https';
        const order = preferred === 'https' ? ['https', 'http'] : ['http', 'https'];
        let lastErr = null;
        for (const protocol of order) {
            for (let attempt = 0; attempt < 2; attempt++) {
                try {
                    const result = await sendRawRpcOnce(protocol, endpoint.port, endpoint.csrf, method, payloadText);
                    portProtocols.set(endpoint.port, protocol);
                    return result;
                } catch (err) {
                    lastErr = err;
                    if (err && (typeof err.status === 'number' || err.noProtocolRetry)) throw err;
                    if (attempt === 0 && err && err.reusedSocket && !err.isTimeout) continue;
                    break;
                }
            }
        }
        throw lastErr || new Error('Raw RPC failed');
    }

    function extractQuotasMain(rawObjects) {
        const groups = {};
        const models = {};

        const classify = (text) => {
            const s = String(text || '').toLowerCase();
            if (!s) return null;
            if (s.includes('neon')) return { model: 'neon', group: 'gemini' };
            if (s.includes('carbon')) return { model: 'carbon', group: 'gemini' };
            if (s.includes('hydrogen')) return { model: 'hydrogen', group: 'gemini' };
            if (s.includes('opus')) return { model: 'opus', group: 'claude' };
            if (s.includes('sonnet')) return { model: 'sonnet', group: 'claude' };
            if (s.includes('haiku')) return { model: 'haiku', group: 'claude' };
            if (s.includes('gemini')) return { model: null, group: 'gemini' };
            if (s.includes('claude') || s.includes('anthropic')) return { model: null, group: 'claude' };
            return null;
        };

        const parseTimeMs = (val) => {
            if (!val) return null;
            if (typeof val === 'string') {
                const t = Date.parse(val);
                return Number.isFinite(t) ? t : null;
            }
            if (typeof val === 'number' && Number.isFinite(val)) {
                return val > 1e12 ? val : val * 1000;
            }
            if (typeof val === 'object' && val.seconds !== undefined) {
                const sec = Number(val.seconds);
                return Number.isFinite(sec) ? sec * 1000 : null;
            }
            return null;
        };

        const clampPct = (v) => Math.max(0, Math.min(100, Math.round(v)));

        const readBucket = (obj) => {
            if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return null;
            const resetMs = parseTimeMs(obj.resetTime || obj.refreshTime || obj.resetsAt || obj.windowEnd || obj.nextResetTime || obj.expirationTime);
            let pct = null;
            if (typeof obj.remainingFraction === 'number' && Number.isFinite(obj.remainingFraction)) {
                pct = clampPct(obj.remainingFraction * 100);
            } else if (typeof obj.remainingPercentage === 'number' && Number.isFinite(obj.remainingPercentage)) {
                pct = clampPct(obj.remainingPercentage);
            } else if (typeof obj.percentRemaining === 'number' && Number.isFinite(obj.percentRemaining)) {
                pct = clampPct(obj.percentRemaining);
            } else if (typeof obj.usedFraction === 'number' && Number.isFinite(obj.usedFraction)) {
                pct = clampPct((1 - obj.usedFraction) * 100);
            } else if (typeof obj.usedPercentage === 'number' && Number.isFinite(obj.usedPercentage)) {
                pct = clampPct(100 - obj.usedPercentage);
            } else if (typeof obj.remaining === 'number' && typeof obj.limit === 'number' && obj.limit > 0) {
                pct = clampPct((obj.remaining / obj.limit) * 100);
            } else if (obj.isExhausted === true || obj.exhausted === true || obj.limitReached === true) {
                pct = 0;
            } else if (resetMs !== null && resetMs > Date.now() - 60000 &&
                obj.remainingFraction === undefined && obj.usedFraction === undefined &&
                obj.remainingPercentage === undefined && obj.percentRemaining === undefined) {
                // proto3 JSON 默认省略数值 0：存在未来刷新时间但无剩余字段时代表已用尽 (0%)
                pct = 0;
            }
            if (pct === null) return null;
            return { pct, resetMs };
        };

        const mergeEntry = (destMap, key, entry) => {
            if (!key || !entry || typeof entry.pct !== 'number') return;
            const prev = destMap[key];
            if (!prev) {
                destMap[key] = { ...entry };
                return;
            }
            if (entry.fiveHourPct !== undefined && entry.fiveHourPct !== null) prev.fiveHourPct = entry.fiveHourPct;
            if (entry.weeklyPct !== undefined && entry.weeklyPct !== null) prev.weeklyPct = entry.weeklyPct;
            if (prev.fiveHourPct !== null && prev.fiveHourPct !== undefined && prev.weeklyPct !== null && prev.weeklyPct !== undefined) {
                prev.pct = Math.min(prev.fiveHourPct, prev.weeklyPct);
            } else {
                prev.pct = entry.pct;
            }
            if (entry.resetMs && (!prev.resetMs || entry.resetMs < prev.resetMs)) {
                prev.resetMs = entry.resetMs;
            }
        };

        const walk = (node, depth, inheritedTarget) => {
            if (!node || typeof node !== 'object' || depth > 8) return;
            if (Array.isArray(node)) {
                for (let i = 0; i < node.length && i < 64; i++) {
                    walk(node[i], depth + 1, inheritedTarget);
                }
                return;
            }

            let target = inheritedTarget;
            const labelCandidates = [
                node.label, node.groupName, node.groupLabel, node.name, node.title,
                node.modelFamily, node.family, node.modelId, node.groupId,
                node.modelOrAlias && node.modelOrAlias.model,
                node.modelOrAlias && node.modelOrAlias.alias,
            ];
            for (const cand of labelCandidates) {
                const hit = classify(cand);
                if (hit) {
                    target = hit;
                    break;
                }
            }
            if (!target && Array.isArray(node.models)) {
                for (const m of node.models) {
                    const hit = classify(typeof m === 'string' ? m : (m && (m.label || m.model || m.name)));
                    if (hit) {
                        target = { model: null, group: hit.group };
                        break;
                    }
                }
            }

            // 检查 5小时 / 每周 双限额字段
            let fiveBucket = null;
            let weekBucket = null;
            let genericBucket = null;

            for (const [k, v] of Object.entries(node)) {
                if (!v || typeof v !== 'object') continue;
                const kl = k.toLowerCase();
                if (kl.includes('fivehour') || kl.includes('5hour') || kl.includes('5h') || kl.includes('shortterm') || kl.includes('burst')) {
                    fiveBucket = readBucket(v) || fiveBucket;
                } else if (kl.includes('weekly') || kl.includes('week') || kl.includes('longterm')) {
                    weekBucket = readBucket(v) || weekBucket;
                } else if (kl.includes('quota') || kl.includes('ratelimit') || kl === 'limit') {
                    genericBucket = readBucket(v) || genericBucket;
                }
            }

            // 检查直接挂在当前对象上的窗口类型或标量限额
            if (!fiveBucket && !weekBucket) {
                const selfBucket = readBucket(node);
                if (selfBucket && target) {
                    const winStr = String(node.window || node.limitType || node.quotaType || node.period || node.type || '').toLowerCase();
                    if (winStr.includes('five') || winStr.includes('5h') || winStr.includes('hour')) {
                        fiveBucket = selfBucket;
                    } else if (winStr.includes('week')) {
                        weekBucket = selfBucket;
                    } else if (node.quotaInfo !== undefined || node.remainingFraction !== undefined || node.remainingPercentage !== undefined || node.percentRemaining !== undefined) {
                        genericBucket = selfBucket;
                    }
                }
            }

            if (target && (fiveBucket || weekBucket || genericBucket)) {
                const fivePct = fiveBucket ? fiveBucket.pct : null;
                const weekPct = weekBucket ? weekBucket.pct : null;
                let pct = null;
                if (fivePct !== null && weekPct !== null) pct = Math.min(fivePct, weekPct);
                else if (fivePct !== null) pct = fivePct;
                else if (weekPct !== null) pct = weekPct;
                else if (genericBucket) pct = genericBucket.pct;

                const resetMs = (fiveBucket && weekBucket && fivePct <= weekPct ? fiveBucket.resetMs : null)
                    || (weekBucket && fiveBucket && weekPct < fivePct ? weekBucket.resetMs : null)
                    || (fiveBucket && fiveBucket.resetMs)
                    || (weekBucket && weekBucket.resetMs)
                    || (genericBucket && genericBucket.resetMs)
                    || null;

                if (pct !== null) {
                    const entry = { pct, fiveHourPct: fivePct, weeklyPct: weekPct, resetMs };
                    if (target.model) mergeEntry(models, target.model, entry);
                    if (target.group) mergeEntry(groups, target.group, entry);
                }
            }

            for (const [k, v] of Object.entries(node)) {
                if (!v || typeof v !== 'object') continue;
                if (k === 'trajectorySummaries' || k === 'generatorMetadata' || k === 'generatorMetadatas') continue;
                const keyHit = classify(k);
                walk(v, depth + 1, keyHit || target);
            }
        };

        for (const obj of rawObjects) {
            if (obj && typeof obj === 'object') walk(obj, 0, null);
        }
        return { groups, models };
    }

    async function queryModelQuotas(force) {
        const endpoint = getLsEndpoint();
        if (!endpoint) return { ok: false, groups: {}, models: {}, updatedAt: Date.now() };

        if (quotaCache.endpointKey !== endpoint.key) {
            quotaCache = { endpointKey: endpoint.key, data: null, fetchedAt: 0, pending: null, unsupportedMethods: new Set() };
        }
        const age = Date.now() - quotaCache.fetchedAt;
        const ttl = force ? 2500 : 18000;
        if (quotaCache.data && age < ttl) return quotaCache.data;
        if (quotaCache.pending) return quotaCache.pending;

        const targetKey = endpoint.key;
        quotaCache.pending = (async () => {
            const rawResults = [];
            const tryMethod = async (methodName) => {
                if (quotaCache.unsupportedMethods.has(methodName)) return;
                try {
                    const res = await callLsRpcRaw(endpoint, methodName, {});
                    if (res && typeof res === 'object') rawResults.push(res);
                } catch (err) {
                    if (err && (err.status === 404 || err.status === 400 || err.status === 501)) {
                        quotaCache.unsupportedMethods.add(methodName);
                    }
                }
            };

            await Promise.all([
                tryMethod('GetUserStatus'),
                tryMethod('GetUserQuotaSummary'),
            ]);

            const parsed = extractQuotasMain(rawResults);
            const hasAny = Object.keys(parsed.groups).length > 0 || Object.keys(parsed.models).length > 0;
            const result = {
                ok: hasAny || rawResults.length > 0,
                groups: parsed.groups,
                models: parsed.models,
                updatedAt: Date.now(),
            };
            if (quotaCache.endpointKey === targetKey) {
                quotaCache.data = result;
                quotaCache.fetchedAt = Date.now();
            }
            return result;
        })()
            .catch(() => quotaCache.data || { ok: false, groups: {}, models: {}, updatedAt: Date.now() })
            .finally(() => {
                if (quotaCache.endpointKey === targetKey) {
                    quotaCache.pending = null;
                }
            });

        return quotaCache.pending;
    }

    ipcMain.handle('ag-ctx:quotas', async (event, force) => {
        const senderUrl = event && event.senderFrame ? event.senderFrame.url : '';
        if (!LOCAL_ORIGIN_RE.test(senderUrl)) {
            return { ok: false, groups: {}, models: {}, updatedAt: Date.now() };
        }
        return queryModelQuotas(Boolean(force));
    });

    // -------------------------------------------------------------------------
    // 4. 渲染层注入脚本（函数体直接序列化注入，避免模板字符串转义陷阱）
    // -------------------------------------------------------------------------

    function rendererBootstrap() {
        if (window.__agCtxMonitorInstalled) return;
        if (!window.__agCtxBridge || typeof window.__agCtxBridge.getMetrics !== 'function') return;
        window.__agCtxMonitorInstalled = true;

        const RING_HOST_CLASS = 'ag-ctx-monitor-host';
        const SPEED_HOST_CLASS = 'ag-ctx-speed-host';
        const CARD_PORTAL_ID = 'ag-ctx-card-portal';
        const MODEL_STYLE_ID = 'ag-model-enhancer-style';
        const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

        const MODEL_PROFILES = [
            {
                key: 'neon',
                group: 'gemini',
                groupLabel: 'Gemini',
                matchRowRe: /^Gemini\s+4\s+Neon(?:\s*·\s*.*)?$/i,
                matchAnyRe: /\bGemini\s+4\s+Neon\b/i,
                baseName: 'Gemini 4 Neon',
                tag: '顶级旗舰',
                desc: '适合最难、跨多步的长周期复杂任务（耗额度高）',
            },
            {
                key: 'carbon',
                group: 'gemini',
                groupLabel: 'Gemini',
                matchRowRe: /^Gemini\s+4\s+Carbon(?:\s*·\s*.*)?$/i,
                matchAnyRe: /\bGemini\s+4\s+Carbon\b/i,
                baseName: 'Gemini 4 Carbon',
                tag: '主力推理',
                desc: '适合日常复杂编程、Bug 排查与深度分析（均衡首选）',
            },
            {
                key: 'hydrogen',
                group: 'gemini',
                groupLabel: 'Gemini',
                matchRowRe: /^Gemini\s+4\s+Hydrogen(?:\s*·\s*.*)?$/i,
                matchAnyRe: /\bGemini\s+4\s+Hydrogen\b/i,
                baseName: 'Gemini 4 Hydrogen',
                tag: '轻量极速',
                desc: '适合简单修改、快速问答与常规执行（最省额度）',
            },
            {
                key: 'orchestrator',
                group: 'gemini',
                groupLabel: 'Gemini',
                matchRowRe: /^(?:Orchestrator|编排器)(?:\s*·\s*.*)?$/i,
                matchAnyRe: /(?:^|\b)Orchestrator(?:\b|$)|编排器/i,
                baseName: '编排器',
                tag: '自动分工',
                desc: '高智模型做规划 + 快模型干杂活（兼顾质量与省额度）',
            },
            {
                key: 'opus',
                group: 'claude',
                groupLabel: 'Claude',
                matchRowRe: /^Claude\s+Opus(?:\s+[\d.]+)?(?:\s*·\s*.*)?$/i,
                matchAnyRe: /\bClaude\s+Opus(?:\s+[\d.]+)?\b/i,
                baseName: null,
                tag: 'Claude 旗舰',
                desc: '适合复杂架构设计、深度推理与代码审查（耗额度高）',
            },
            {
                key: 'sonnet',
                group: 'claude',
                groupLabel: 'Claude',
                matchRowRe: /^Claude\s+Sonnet(?:\s+[\d.]+)?(?:\s*·\s*.*)?$/i,
                matchAnyRe: /\bClaude\s+Sonnet(?:\s+[\d.]+)?\b/i,
                baseName: null,
                tag: 'Claude 主力',
                desc: '适合高频写代码、前端开发与日常任务（均衡流畅）',
            },
            {
                key: 'haiku',
                group: 'claude',
                groupLabel: 'Claude',
                matchRowRe: /^Claude\s+Haiku(?:\s+[\d.]+)?(?:\s*·\s*.*)?$/i,
                matchAnyRe: /\bClaude\s+Haiku(?:\s+[\d.]+)?\b/i,
                baseName: null,
                tag: 'Claude 轻量',
                desc: '适合快速问答与轻量修改（省额度）',
            },
        ];

        const EFFORT_WORD_MAP = {
            minimal: '极低',
            low: '低',
            medium: '中等',
            high: '高',
            xhigh: '超高',
            max: '最高',
            new: '新',
        };

        const instances = new Map();
        const payloadCache = new Map();
        const PAYLOAD_CACHE_MAX = 64;
        function cachePayload(convId, payload) {
            if (!convId || !payload) return;
            payloadCache.delete(convId);
            payloadCache.set(convId, payload);
            while (payloadCache.size > PAYLOAD_CACHE_MAX) {
                payloadCache.delete(payloadCache.keys().next().value);
            }
        }

        const quotaState = {
            groups: {},
            models: {},
            lastFetchAt: 0,
            isFetching: false,
        };

        let cardPortal = null;
        let cardRoot = null;
        let activeInst = null;
        let pinnedOpen = false;
        let hoverOpen = false;
        let breakdownOpen = false;
        let hoverTimer = null;
        let closeTimer = null;
        let layoutScheduled = false;
        let attrSyncTimer = null;

        function isVisible(el) {
            return Boolean(el && el.isConnected && !el.closest('[hidden],[inert]') && el.getClientRects().length > 0 && getComputedStyle(el).visibility !== 'hidden');
        }

        function getBoundedText(el, maxLen = 600) {
            if (!el) return '';
            let out = '';
            const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
            let cur;
            while ((cur = walker.nextNode())) {
                if (cur.parentElement && cur.parentElement.closest('[data-ag-localization-skip="true"]')) continue;
                out += ' ' + (cur.nodeValue || '');
                if (out.length >= maxLen) return out.slice(0, maxLen);
            }
            return out.trim();
        }

        function matchModelProfileByRowText(raw) {
            const t = String(raw || '').trim();
            if (!t) return null;
            for (const p of MODEL_PROFILES) {
                if (p.matchRowRe.test(t)) return p;
            }
            return null;
        }

        function matchModelProfileAnywhere(raw) {
            const t = String(raw || '').trim();
            if (!t) return null;
            for (const p of MODEL_PROFILES) {
                if (p.matchAnyRe.test(t)) return p;
            }
            return null;
        }

        function formatFriendlyModelName(rawModelStr) {
            const s = String(rawModelStr || '').trim();
            if (!s) return '—';
            const effortRe = /\((Minimal|Low|Medium|High|XHigh|Max)\)/gi;
            let cleaned = s.replace(effortRe, (_, eff) => {
                const cn = EFFORT_WORD_MAP[String(eff).toLowerCase()];
                return cn ? `(${cn})` : `(${eff})`;
            });
            const prof = matchModelProfileAnywhere(cleaned);
            if (prof && !cleaned.includes('·')) {
                const baseMatch = cleaned.match(prof.matchAnyRe);
                if (baseMatch) {
                    const matchedTitle = prof.baseName || baseMatch[0];
                    cleaned = cleaned.replace(baseMatch[0], `${matchedTitle} · ${prof.tag}`);
                }
            }
            return cleaned;
        }

        function formatCompactTokens(n) {
            if (typeof n !== 'number' || !Number.isFinite(n)) return '—';
            if (n >= 1e9) return (n / 1e9).toFixed(2).replace(/\.?0+$/, '') + 'B';
            if (n >= 1e6) return (n / 1e6).toFixed(2).replace(/\.?0+$/, '') + 'M';
            if (n >= 1e3) return (n / 1e3).toFixed(1).replace(/\.0$/, '') + 'K';
            return String(n);
        }

        function formatExactTokens(n) {
            if (typeof n !== 'number' || !Number.isFinite(n)) return '—';
            return n.toLocaleString('en-US');
        }

        function formatApproxChineseWords(tokens) {
            if (typeof tokens !== 'number' || !Number.isFinite(tokens) || tokens <= 0) return '0 字';
            const words = Math.max(1, Math.round(tokens * 0.7));
            if (words >= 10000) {
                const wan = (words / 10000).toFixed(words >= 100000 ? 0 : 1).replace(/\.0$/, '');
                return `约 ${wan} 万字`;
            }
            return `约 ${words.toLocaleString('en-US')} 字`;
        }

        function formatBeginnerCache(cacheObj) {
            const target = (cacheObj && cacheObj.latest && typeof cacheObj.latest.hitRate === 'number')
                ? cacheObj.latest
                : (cacheObj && cacheObj.session && typeof cacheObj.session.hitRate === 'number' ? cacheObj.session : null);
            if (!target || typeof target.totalTokens !== 'number' || target.totalTokens <= 0) {
                return { text: '首轮对话无需重读历史', tone: 'muted', title: '新会话首轮不产生历史上下文重复读取' };
            }
            const pct = Math.round((target.hitRate || 0) * 100);
            const title = `缓存命中 ${formatExactTokens(target.readTokens)} / 总输入 ${formatExactTokens(target.totalTokens)} Tokens`;
            if (pct <= 0) {
                return { text: '本轮已重新建立历史缓存', tone: 'muted', title };
            }
            return { text: `已自动免除 ${pct}% 重复消耗`, tone: 'good', title };
        }

        function formatBeginnerSpeed(speed, running) {
            const hasLatest = Boolean(speed && typeof speed.latestTps === 'number' && Number.isFinite(speed.latestTps));
            const hasSession = Boolean(speed && typeof speed.sessionTps === 'number' && Number.isFinite(speed.sessionTps));
            const tps = hasLatest ? speed.latestTps : (hasSession ? speed.sessionTps : null);
            if (tps === null) {
                return {
                    text: running ? '正在思考回复...' : '发消息后显示',
                    title: running ? 'AI 正在推理生成中' : '发送消息后自动测算生成速度',
                };
            }
            const charsPerSec = Math.max(1, Math.round(tps * 1.4));
            const grade = tps >= 55 ? '飞快' : (tps >= 22 ? '流畅' : '正常');
            const rawTip = `原始速率: ${tps.toFixed(1)} Tokens/秒`;
            return {
                text: `${grade}（约 ${charsPerSec} 字/秒）`,
                title: rawTip,
            };
        }

        function formatResetCountdown(resetMs) {
            if (typeof resetMs !== 'number' || !Number.isFinite(resetMs)) return '';
            const diffSec = Math.round((resetMs - Date.now()) / 1000);
            if (diffSec <= 0) return '即将刷新';
            if (diffSec < 60) return '不到 1 分钟后刷新';
            const mins = Math.floor(diffSec / 60);
            if (mins < 60) return `约 ${mins} 分钟后刷新`;
            const hours = Math.floor(mins / 60);
            const remMins = mins % 60;
            if (hours < 24) {
                return remMins > 0 ? `约 ${hours} 小时 ${remMins} 分后刷新` : `约 ${hours} 小时后刷新`;
            }
            const days = Math.floor(hours / 24);
            const remHours = hours % 24;
            return remHours > 0 ? `约 ${days} 天 ${remHours} 小时后刷新` : `约 ${days} 天后刷新`;
        }

        function ingestRawQuotaPayload(rawObj) {
            if (!rawObj || typeof rawObj !== 'object') return false;
            let changed = false;

            const classify = (text) => {
                const s = String(text || '').toLowerCase();
                if (!s) return null;
                if (s.includes('neon')) return { model: 'neon', group: 'gemini' };
                if (s.includes('carbon')) return { model: 'carbon', group: 'gemini' };
                if (s.includes('hydrogen')) return { model: 'hydrogen', group: 'gemini' };
                if (s.includes('opus')) return { model: 'opus', group: 'claude' };
                if (s.includes('sonnet')) return { model: 'sonnet', group: 'claude' };
                if (s.includes('haiku')) return { model: 'haiku', group: 'claude' };
                if (s.includes('gemini')) return { model: null, group: 'gemini' };
                if (s.includes('claude') || s.includes('anthropic')) return { model: null, group: 'claude' };
                return null;
            };

            const parseTimeMs = (val) => {
                if (!val) return null;
                if (typeof val === 'string') {
                    const t = Date.parse(val);
                    return Number.isFinite(t) ? t : null;
                }
                if (typeof val === 'number' && Number.isFinite(val)) return val > 1e12 ? val : val * 1000;
                if (typeof val === 'object' && val.seconds !== undefined) {
                    const sec = Number(val.seconds);
                    return Number.isFinite(sec) ? sec * 1000 : null;
                }
                return null;
            };

            const clampPct = (v) => Math.max(0, Math.min(100, Math.round(v)));

            const readBucket = (obj) => {
                if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return null;
                const resetMs = parseTimeMs(obj.resetTime || obj.refreshTime || obj.resetsAt || obj.windowEnd || obj.nextResetTime);
                let pct = null;
                if (typeof obj.remainingFraction === 'number' && Number.isFinite(obj.remainingFraction)) {
                    pct = clampPct(obj.remainingFraction * 100);
                } else if (typeof obj.remainingPercentage === 'number' && Number.isFinite(obj.remainingPercentage)) {
                    pct = clampPct(obj.remainingPercentage);
                } else if (typeof obj.percentRemaining === 'number' && Number.isFinite(obj.percentRemaining)) {
                    pct = clampPct(obj.percentRemaining);
                } else if (typeof obj.usedFraction === 'number' && Number.isFinite(obj.usedFraction)) {
                    pct = clampPct((1 - obj.usedFraction) * 100);
                } else if (typeof obj.usedPercentage === 'number' && Number.isFinite(obj.usedPercentage)) {
                    pct = clampPct(100 - obj.usedPercentage);
                } else if (typeof obj.remaining === 'number' && typeof obj.limit === 'number' && obj.limit > 0) {
                    pct = clampPct((obj.remaining / obj.limit) * 100);
                } else if (obj.isExhausted === true || obj.exhausted === true || obj.limitReached === true) {
                    pct = 0;
                } else if (resetMs !== null && resetMs > Date.now() - 60000 &&
                    obj.remainingFraction === undefined && obj.usedFraction === undefined &&
                    obj.remainingPercentage === undefined && obj.percentRemaining === undefined) {
                    pct = 0;
                }
                if (pct === null) return null;
                return { pct, resetMs };
            };

            const applyEntry = (destMap, key, entry) => {
                if (!key || !entry || typeof entry.pct !== 'number') return;
                const prev = destMap[key] || {};
                const next = {
                    pct: entry.pct,
                    fiveHourPct: entry.fiveHourPct !== null && entry.fiveHourPct !== undefined ? entry.fiveHourPct : (prev.fiveHourPct ?? null),
                    weeklyPct: entry.weeklyPct !== null && entry.weeklyPct !== undefined ? entry.weeklyPct : (prev.weeklyPct ?? null),
                    resetMs: entry.resetMs || prev.resetMs || null,
                };
                if (next.fiveHourPct !== null && next.weeklyPct !== null) {
                    next.pct = Math.min(next.fiveHourPct, next.weeklyPct);
                }
                if (!prev || prev.pct !== next.pct || prev.fiveHourPct !== next.fiveHourPct || prev.weeklyPct !== next.weeklyPct) {
                    changed = true;
                }
                destMap[key] = next;
            };

            // 若已是主进程 ag-ctx:quotas 返回的结构
            if (rawObj.groups && rawObj.models && typeof rawObj.groups === 'object' && typeof rawObj.models === 'object') {
                for (const [gk, gv] of Object.entries(rawObj.groups)) applyEntry(quotaState.groups, gk, gv);
                for (const [mk, mv] of Object.entries(rawObj.models)) applyEntry(quotaState.models, mk, mv);
                return changed;
            }

            const walk = (node, depth, inherited) => {
                if (!node || typeof node !== 'object' || depth > 8) return;
                if (Array.isArray(node)) {
                    for (let i = 0; i < node.length && i < 64; i++) walk(node[i], depth + 1, inherited);
                    return;
                }
                let target = inherited;
                const cands = [
                    node.label, node.groupName, node.groupLabel, node.name, node.title,
                    node.modelFamily, node.family, node.modelId, node.groupId,
                    node.modelOrAlias && node.modelOrAlias.model,
                    node.modelOrAlias && node.modelOrAlias.alias,
                ];
                for (const c of cands) {
                    const hit = classify(c);
                    if (hit) { target = hit; break; }
                }
                let fiveB = null;
                let weekB = null;
                let genB = null;
                for (const [k, v] of Object.entries(node)) {
                    if (!v || typeof v !== 'object') continue;
                    const kl = k.toLowerCase();
                    if (kl.includes('fivehour') || kl.includes('5hour') || kl.includes('5h') || kl.includes('shortterm')) {
                        fiveB = readBucket(v) || fiveB;
                    } else if (kl.includes('weekly') || kl.includes('week') || kl.includes('longterm')) {
                        weekB = readBucket(v) || weekB;
                    } else if (kl.includes('quota') || kl.includes('ratelimit') || kl === 'limit') {
                        genB = readBucket(v) || genB;
                    }
                }
                if (!fiveB && !weekB && target) {
                    const selfB = readBucket(node);
                    if (selfB && (node.remainingFraction !== undefined || node.remainingPercentage !== undefined || node.percentRemaining !== undefined)) {
                        genB = selfB;
                    }
                }
                if (target && (fiveB || weekB || genB)) {
                    const fp = fiveB ? fiveB.pct : null;
                    const wp = weekB ? weekB.pct : null;
                    const pct = (fp !== null && wp !== null) ? Math.min(fp, wp) : (fp !== null ? fp : (wp !== null ? wp : genB.pct));
                    const resetMs = (fiveB && fiveB.resetMs) || (weekB && weekB.resetMs) || (genB && genB.resetMs) || null;
                    const entry = { pct, fiveHourPct: fp, weeklyPct: wp, resetMs };
                    if (target.model) applyEntry(quotaState.models, target.model, entry);
                    if (target.group) applyEntry(quotaState.groups, target.group, entry);
                }
                for (const [k, v] of Object.entries(node)) {
                    if (!v || typeof v !== 'object') continue;
                    if (k === 'trajectorySummaries' || k === 'generatorMetadata' || k === 'generatorMetadatas') continue;
                    walk(v, depth + 1, classify(k) || target);
                }
            };

            walk(rawObj, 0, null);
            return changed;
        }

        // 被动只读监听渲染层自身的 LanguageServerService 配额/状态响应（零侵入）
        try {
            const origFetch = window.fetch;
            if (typeof origFetch === 'function' && !origFetch.__agQuotaObserved) {
                const wrappedFetch = function (...args) {
                    const p = origFetch.apply(this, args);
                    try {
                        const reqUrl = typeof args[0] === 'string' ? args[0] : (args[0] && args[0].url) || '';
                        if (reqUrl.includes('LanguageServerService/') && /Status|Quota|Limit|Usage|Model|Plan/i.test(reqUrl)) {
                            p.then((res) => {
                                if (res && res.ok && typeof res.clone === 'function') {
                                    res.clone().json().then((json) => {
                                        if (ingestRawQuotaPayload(json)) {
                                            refreshAllQuotaBadges();
                                        }
                                    }).catch(() => {});
                                }
                            }).catch(() => {});
                        }
                    } catch {}
                    return p;
                };
                wrappedFetch.__agQuotaObserved = true;
                window.fetch = wrappedFetch;
            }
        } catch {}

        async function refreshQuotas(force = false) {
            if (!window.__agCtxBridge || typeof window.__agCtxBridge.getQuotas !== 'function') return;
            if (quotaState.isFetching) return;
            const now = Date.now();
            if (!force && quotaState.lastFetchAt > 0 && (now - quotaState.lastFetchAt) < 15000) return;
            quotaState.isFetching = true;
            quotaState.lastFetchAt = now;
            try {
                const res = await window.__agCtxBridge.getQuotas(force);
                if (res && ingestRawQuotaPayload(res)) {
                    refreshAllQuotaBadges();
                }
            } catch {} finally {
                quotaState.isFetching = false;
            }
        }

        function resolveQuotaForProfile(profile, fallbackRowText) {
            let prof = profile;
            if (prof && prof.key === 'orchestrator' && fallbackRowText) {
                if (/Claude/i.test(fallbackRowText)) prof = { key: 'sonnet', group: 'claude', groupLabel: 'Claude' };
                else if (/Neon/i.test(fallbackRowText)) prof = { key: 'neon', group: 'gemini', groupLabel: 'Gemini' };
            }
            if (!prof) {
                return { pct: null, fiveHourPct: null, weeklyPct: null, resetMs: null, groupLabel: '模型' };
            }
            const hit = quotaState.models[prof.key] || quotaState.groups[prof.group] || null;
            if (!hit || typeof hit.pct !== 'number') {
                return { pct: null, fiveHourPct: null, weeklyPct: null, resetMs: null, groupLabel: prof.groupLabel || '模型' };
            }
            return {
                pct: hit.pct,
                fiveHourPct: hit.fiveHourPct ?? null,
                weeklyPct: hit.weeklyPct ?? null,
                resetMs: hit.resetMs ?? null,
                groupLabel: prof.groupLabel || '模型',
            };
        }

        function getBatteryColor(pct, dark) {
            if (pct === null || pct === undefined) {
                return dark ? 'rgba(164, 173, 190, 0.72)' : 'rgba(100, 116, 139, 0.78)';
            }
            if (pct <= 20) return dark ? '#ef4444' : '#dc2626';
            if (pct <= 50) return dark ? '#f59e0b' : '#d97706';
            return dark ? '#22c55e' : '#16a34a';
        }

        function buildQuotaTooltip(qInfo) {
            if (!qInfo || qInfo.pct === null) {
                return `${qInfo ? qInfo.groupLabel : '模型'}剩余额度加载中（点击可展开菜单或查看用量）`;
            }
            const parts = [`${qInfo.groupLabel} 组剩余额度 ${qInfo.pct}%`];
            const details = [];
            if (qInfo.fiveHourPct !== null) details.push(`5小时限额剩余 ${qInfo.fiveHourPct}%`);
            if (qInfo.weeklyPct !== null) details.push(`每周限额剩余 ${qInfo.weeklyPct}%`);
            const resetTip = formatResetCountdown(qInfo.resetMs);
            if (resetTip) details.push(resetTip);
            return details.length > 0 ? `${parts[0]}（${details.join(' · ')}）` : parts[0];
        }

        function renderBatteryDom(container, qInfo, dark, showPrefixWord = true) {
            if (!container) return;
            const pct = qInfo && typeof qInfo.pct === 'number' ? Math.max(0, Math.min(100, Math.round(qInfo.pct))) : null;
            const color = getBatteryColor(pct, dark);
            const fillWidth = pct !== null ? Math.round((pct / 100) * 14) : 0;
            const labelStr = pct !== null
                ? (showPrefixWord ? `额度 ${pct}%` : `${pct}%`)
                : (showPrefixWord ? '额度 --%' : '--%');
            const tip = buildQuotaTooltip(qInfo);

            const sig = `${pct}:${dark ? 1 : 0}:${showPrefixWord ? 1 : 0}:${tip}`;
            if (container.getAttribute('data-ag-bat-sig') === sig) return;
            container.setAttribute('data-ag-bat-sig', sig);
            container.title = tip;
            container.setAttribute('aria-label', tip);
            container.style.color = color;

            const svg = svgEl(
                'svg',
                { width: '21', height: '11', viewBox: '0 0 22 12', fill: 'none', 'aria-hidden': 'true', style: 'flex:none;display:block;' },
                svgEl('rect', {
                    x: '1',
                    y: '1.5',
                    width: '18',
                    height: '9',
                    rx: '2',
                    stroke: color,
                    'stroke-width': '1.35',
                    opacity: pct === 0 ? '1' : '0.88',
                }),
                svgEl('path', {
                    d: 'M20.2 4.2v3.6',
                    stroke: color,
                    'stroke-width': '1.5',
                    'stroke-linecap': 'round',
                }),
                fillWidth > 0
                    ? svgEl('rect', {
                        x: '2.5',
                        y: '3',
                        width: String(fillWidth),
                        height: '6',
                        rx: '1',
                        fill: color,
                    })
                    : null
            );
            const txt = h('span', { style: 'font-variant-numeric:tabular-nums;font-weight:600;line-height:1;white-space:nowrap;' }, labelStr);
            while (container.firstChild) container.removeChild(container.firstChild);
            container.appendChild(svg);
            container.appendChild(txt);
        }

        function ensureGlobalModelStyles() {
            if (document.getElementById(MODEL_STYLE_ID)) return;
            const head = document.head || document.documentElement;
            if (!head) return;
            const st = document.createElement('style');
            st.id = MODEL_STYLE_ID;
            st.textContent = `
                .ag-model-menu-wide {
                    min-width: 396px !important;
                    max-width: min(468px, 95vw) !important;
                }
                .ag-model-row-flex {
                    display: flex !important;
                    flex-wrap: wrap !important;
                    align-items: center !important;
                    height: auto !important;
                    min-height: 44px !important;
                    padding-top: 5px !important;
                    padding-bottom: 5px !important;
                    row-gap: 2px !important;
                }
                .ag-model-row-battery {
                    display: inline-flex;
                    align-items: center;
                    gap: 4px;
                    margin-left: auto;
                    margin-right: 6px;
                    font-size: 11.5px;
                    order: 1;
                    flex: 0 0 auto;
                }
                .ag-model-row-sub {
                    flex: 0 0 100%;
                    width: 100%;
                    order: 3;
                    font-size: 11.5px;
                    line-height: 1.35;
                    opacity: 0.68;
                    white-space: nowrap;
                    overflow: hidden;
                    text-overflow: ellipsis;
                    pointer-events: none;
                }
            `;
            head.appendChild(st);
        }

        function detectDarkTheme(targetBox) {
            const html = document.documentElement;
            if (html.classList.contains('dark')) return true;
            if (html.classList.contains('light')) return false;
            const probeEls = [document.body, targetBox, html].filter(Boolean);
            for (const el of probeEls) {
                const bg = getComputedStyle(el).backgroundColor;
                const m = bg && bg.match(/rgba?\((\d+),\s*(\d+),\s*(\d+)(?:,\s*([\d.]+))?\)/);
                if (!m) continue;
                const alpha = m[4] === undefined ? 1 : Number(m[4]);
                if (alpha === 0) continue;
                const lum = (0.2126 * Number(m[1]) + 0.7152 * Number(m[2]) + 0.0722 * Number(m[3])) / 255;
                return lum < 0.5;
            }
            return matchMedia('(prefers-color-scheme: dark)').matches;
        }

        function resolveSpeedAnchor(container, modelBtn) {
            if (!modelBtn || !isVisible(modelBtn)) {
                return { speedParent: null, speedAfter: null };
            }
            const isOwnChild = (el) => Boolean(
                el && el.classList && (el.classList.contains(SPEED_HOST_CLASS) || el.classList.contains(RING_HOST_CLASS))
            );
            let anchor = modelBtn;
            let p = anchor.parentElement;
            for (let depth = 0; depth < 8 && p && container.contains(p); depth++) {
                const cs = getComputedStyle(p);
                const isRowFlex = (cs.display === 'flex' || cs.display === 'inline-flex')
                    && !(cs.flexDirection && cs.flexDirection.startsWith('column'));
                if (isRowFlex) {
                    return { speedParent: p, speedAfter: anchor };
                }
                if (p === container) break;
                const nativeChildren = Array.from(p.children).filter((ch) => !isOwnChild(ch));
                if (nativeChildren.length === 1 && p.parentElement && container.contains(p.parentElement)) {
                    anchor = p;
                    p = p.parentElement;
                } else {
                    break;
                }
            }
            p = modelBtn.parentElement;
            if (p && container.contains(p)) {
                return { speedParent: p, speedAfter: modelBtn };
            }
            return { speedParent: null, speedAfter: null };
        }

        function findAllComposers() {
            const boxes = Array.from(document.querySelectorAll('[data-testid="agent-input-box"]')).filter(isVisible);
            const candidates = [];
            for (const box of boxes) {
                const footer = box.querySelector('.agy-composer-footer, [data-agent-composer-root]');
                if (footer && isVisible(footer) && footer.children.length >= 2) {
                    const rightGroup = footer.lastElementChild;
                    const leftGroup = footer.firstElementChild;
                    if (rightGroup && isVisible(rightGroup)) {
                        const sendEl = rightGroup.querySelector('[data-testid="send-button"], .agy-send-button, [data-testid="input-cancel-button"]');
                        let beforeNode = null;
                        if (sendEl) {
                            beforeNode = sendEl;
                            while (beforeNode && beforeNode.parentElement !== rightGroup) {
                                beforeNode = beforeNode.parentElement;
                            }
                        }
                        const modelBtn = footer.querySelector('[data-testid="model-selector-trigger"]');
                        const { speedParent, speedAfter } = resolveSpeedAnchor(footer, modelBtn);
                        candidates.push({
                            box,
                            toolbar: footer,
                            mountParent: rightGroup,
                            beforeNode,
                            afterNode: null,
                            leftGroup,
                            modelBtn,
                            speedParent,
                            speedAfter,
                        });
                        continue;
                    }
                }

                const modelBtn = box.querySelector('[data-testid="model-selector-trigger"]');
                if (!modelBtn || !isVisible(modelBtn)) continue;
                const row = modelBtn.closest('.agy-composer-footer, [data-agent-composer-root], [data-testid="input-box-bottom-toolbar"]') || modelBtn.parentElement;
                if (!row || !isVisible(row)) continue;
                let leftGroup = modelBtn.parentElement;
                while (leftGroup && leftGroup.parentElement && leftGroup !== row && leftGroup.parentElement !== row) {
                    leftGroup = leftGroup.parentElement;
                }
                if (!leftGroup) leftGroup = row;
                let branch = modelBtn;
                while (branch && branch.parentElement !== leftGroup) branch = branch.parentElement;
                const { speedParent, speedAfter } = resolveSpeedAnchor(row, modelBtn);
                candidates.push({
                    box,
                    toolbar: row,
                    mountParent: leftGroup,
                    beforeNode: branch ? branch.nextSibling : null,
                    afterNode: branch || null,
                    leftGroup,
                    modelBtn,
                    speedParent,
                    speedAfter,
                });
            }
            return candidates;
        }

        function resolveConversationId(comp) {
            if (!comp || !comp.box || !comp.box.isConnected) return null;
            const readValidId = (el) => {
                if (!el) return null;
                const val = el.getAttribute('data-cascade-id');
                return UUID_RE.test(val || '') ? val.toLowerCase() : null;
            };

            let branch = null;
            for (let el = comp.box, hops = 0; el && el !== document.body && hops < 28; branch = el, el = el.parentElement, hops++) {
                if (el.matches('[data-testid="conversation-view"]')) {
                    return readValidId(el);
                }
                const direct = readValidId(el);
                if (direct) return direct;

                if (branch) {
                    for (const sibling of el.children) {
                        if (sibling === branch || sibling.contains(comp.box)) continue;
                        if (!isVisible(sibling)) continue;
                        const subView = sibling.matches('[data-testid="subagent-tab-conversation"],[data-testid="side-question-tab-conversation"]')
                            ? sibling
                            : sibling.querySelector('[data-testid="subagent-tab-conversation"],[data-testid="side-question-tab-conversation"]');
                        if (subView && isVisible(subView)) {
                            return readValidId(subView);
                        }
                    }
                }
                if (el.matches('[data-testid="side-question-tab-content"],[data-media-drop-scope="subpane"],aside,[role="tabpanel"],[data-pane-id]')) {
                    return null;
                }
            }

            const pathMatch = location.pathname.match(/\/c\/([0-9a-f-]{36})/i);
            return pathMatch && UUID_RE.test(pathMatch[1]) ? pathMatch[1].toLowerCase() : null;
        }

        function h(tag, attrs, ...children) {
            const el = document.createElement(tag);
            if (attrs) {
                for (const [k, v] of Object.entries(attrs)) {
                    if (v !== undefined && v !== null) el.setAttribute(k, String(v));
                }
            }
            for (const ch of children) {
                if (ch === undefined || ch === null) continue;
                el.appendChild(typeof ch === 'string' ? document.createTextNode(ch) : ch);
            }
            return el;
        }

        function svgEl(tag, attrs, ...children) {
            const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
            if (attrs) {
                for (const [k, v] of Object.entries(attrs)) {
                    if (v !== undefined && v !== null) el.setAttribute(k, String(v));
                }
            }
            for (const ch of children) {
                if (ch) el.appendChild(ch);
            }
            return el;
        }

        const THEME_VARS_CSS = `
            :host {
                --ctx-fg: rgba(235, 238, 245, 0.94);
                --ctx-muted: rgba(164, 173, 190, 0.80);
                --ctx-pill-hover: rgba(255, 255, 255, 0.08);
                --ctx-pill-active: rgba(255, 255, 255, 0.13);
                --ctx-track: rgba(255, 255, 255, 0.12);
                --ctx-card-bg: rgba(24, 27, 34, 0.96);
                --ctx-card-border: rgba(255, 255, 255, 0.12);
                --ctx-card-shadow: 0 12px 32px rgba(0, 0, 0, 0.44);
                --ctx-divider: rgba(255, 255, 255, 0.08);
                --ctx-badge-bg: rgba(255, 255, 255, 0.07);
                --ctx-advice-bg: rgba(255, 255, 255, 0.045);
                --ctx-ok: #22c55e;
                --ctx-warn: #f59e0b;
                --ctx-danger: #ef4444;
                --ctx-idle: #22c55e;
                --ctx-tone: var(--ctx-ok);
                font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
            }
            :host([data-theme="light"]) {
                --ctx-fg: rgba(23, 27, 36, 0.94);
                --ctx-muted: rgba(88, 96, 112, 0.86);
                --ctx-pill-hover: rgba(15, 23, 42, 0.06);
                --ctx-pill-active: rgba(15, 23, 42, 0.10);
                --ctx-track: rgba(15, 23, 42, 0.10);
                --ctx-card-bg: rgba(255, 255, 255, 0.97);
                --ctx-card-border: rgba(15, 23, 42, 0.11);
                --ctx-card-shadow: 0 12px 28px rgba(15, 23, 42, 0.14);
                --ctx-divider: rgba(15, 23, 42, 0.08);
                --ctx-badge-bg: rgba(15, 23, 42, 0.05);
                --ctx-advice-bg: rgba(15, 23, 42, 0.035);
                --ctx-ok: #16a34a;
                --ctx-warn: #d97706;
                --ctx-danger: #dc2626;
                --ctx-idle: #16a34a;
            }
            :host([data-level="normal"]) { --ctx-tone: var(--ctx-ok); }
            :host([data-level="warn"]) { --ctx-tone: var(--ctx-warn); }
            :host([data-level="danger"]) { --ctx-tone: var(--ctx-danger); }
            :host([data-level="idle"]) { --ctx-tone: var(--ctx-idle); }
            * { box-sizing: border-box; }
        `;

        function getPortalMountParent() {
            return document.body || document.documentElement;
        }

        function ensureCardPortal() {
            if (!cardPortal) {
                cardPortal = document.createElement('div');
                cardPortal.id = CARD_PORTAL_ID;
                cardPortal.setAttribute('data-ag-localization-skip', 'true');
                cardPortal.style.cssText = 'position:fixed;left:0;top:0;width:0;height:0;overflow:visible;z-index:2147483647;pointer-events:none;';
                cardRoot = cardPortal.attachShadow({ mode: 'open' });

                const styleEl = document.createElement('style');
                styleEl.textContent = `
                    ${THEME_VARS_CSS}
                    .card {
                        pointer-events: auto;
                        position: fixed;
                        z-index: 2147483647;
                        width: 328px;
                        max-width: calc(100vw - 16px);
                        padding: 14px 15px 12px;
                        border-radius: 15px;
                        background: var(--ctx-card-bg);
                        backdrop-filter: blur(14px);
                        -webkit-backdrop-filter: blur(14px);
                        border: 1px solid var(--ctx-card-border);
                        box-shadow: var(--ctx-card-shadow);
                        color: var(--ctx-fg);
                        font-size: 12px;
                    }
                    .card[hidden] { display: none; }
                    .card-head {
                        display: flex;
                        align-items: center;
                        justify-content: space-between;
                        gap: 8px;
                        margin-bottom: 10px;
                    }
                    .card-head-left {
                        display: inline-flex;
                        align-items: baseline;
                        gap: 5px;
                        min-width: 0;
                    }
                    .card-title {
                        font-size: 12.5px;
                        font-weight: 650;
                        white-space: nowrap;
                    }
                    .card-subhint {
                        font-size: 11px;
                        color: var(--ctx-muted);
                        white-space: nowrap;
                    }
                    .state-badge {
                        font-size: 11px;
                        font-weight: 600;
                        padding: 2px 8px;
                        border-radius: 999px;
                        background: var(--ctx-badge-bg);
                        color: var(--ctx-tone);
                        white-space: nowrap;
                        flex: none;
                    }
                    .meter-wrap {
                        display: flex;
                        flex-direction: column;
                        gap: 6px;
                        margin-bottom: 10px;
                    }
                    .meter-labels {
                        display: flex;
                        align-items: baseline;
                        justify-content: space-between;
                        gap: 8px;
                        font-size: 11.5px;
                    }
                    .meter-words {
                        font-weight: 550;
                        color: var(--ctx-fg);
                    }
                    .meter-pct {
                        font-variant-numeric: tabular-nums;
                        color: var(--ctx-muted);
                        font-size: 11px;
                        white-space: nowrap;
                    }
                    .meter-bar {
                        width: 100%;
                        height: 9px;
                        border-radius: 999px;
                        background: var(--ctx-track);
                        overflow: hidden;
                    }
                    .meter-fill {
                        height: 100%;
                        width: 0%;
                        border-radius: 999px;
                        background: var(--ctx-tone);
                        transition: width 240ms cubic-bezier(0.22, 1, 0.36, 1), background-color 180ms ease;
                    }
                    .advice-box {
                        padding: 8px 10px;
                        border-radius: 9px;
                        background: var(--ctx-advice-bg);
                        border: 1px solid var(--ctx-card-border);
                        font-size: 11.5px;
                        line-height: 1.5;
                        color: var(--ctx-fg);
                    }
                    :host([data-level="warn"]) .advice-box { border-color: rgba(245, 158, 11, 0.45); }
                    :host([data-level="danger"]) .advice-box { border-color: rgba(239, 68, 68, 0.55); }
                    .card-foot {
                        margin-top: 10px;
                        padding-top: 9px;
                        border-top: 1px solid var(--ctx-divider);
                        display: grid;
                        gap: 6px;
                    }
                    .foot-row {
                        display: flex;
                        align-items: baseline;
                        justify-content: space-between;
                        gap: 10px;
                        font-size: 11.5px;
                    }
                    .stat-label {
                        color: var(--ctx-muted);
                        white-space: nowrap;
                    }
                    .stat-value {
                        font-weight: 550;
                        font-variant-numeric: tabular-nums;
                        text-align: right;
                        overflow: hidden;
                        text-overflow: ellipsis;
                        white-space: nowrap;
                        max-width: 205px;
                    }
                    .stat-value[data-tone="good"] { color: var(--ctx-ok); }
                    .stat-value[data-tone="muted"] { color: var(--ctx-muted); font-weight: 450; }
                    .bd-toggle-row {
                        margin-top: 8px;
                        padding-top: 6px;
                        border-top: 1px dashed var(--ctx-divider);
                        display: flex;
                        justify-content: center;
                    }
                    .bd-toggle {
                        appearance: none;
                        border: 0;
                        margin: 0;
                        background: transparent;
                        color: var(--ctx-muted);
                        display: inline-flex;
                        align-items: center;
                        gap: 4px;
                        height: 20px;
                        padding: 0 8px;
                        border-radius: 6px;
                        font: inherit;
                        font-size: 11px;
                        cursor: pointer;
                    }
                    .bd-toggle:hover {
                        background: var(--ctx-pill-hover);
                        color: var(--ctx-fg);
                    }
                    .bd-chevron {
                        width: 11px;
                        height: 11px;
                        display: block;
                        transition: transform 160ms ease;
                    }
                    .bd-toggle[aria-expanded="true"] .bd-chevron { transform: rotate(180deg); }
                    .breakdown {
                        max-height: 200px;
                        overflow-y: auto;
                        padding-top: 7px;
                        display: flex;
                        flex-direction: column;
                        gap: 5px;
                        scrollbar-width: thin;
                    }
                    .breakdown[hidden] { display: none; }
                    .bd-bar {
                        display: flex;
                        align-items: stretch;
                        gap: 1.5px;
                        width: 100%;
                        height: 7px;
                        border-radius: 999px;
                        overflow: hidden;
                        background: var(--ctx-track);
                        margin-bottom: 3px;
                        flex: none;
                    }
                    .bd-bar[hidden] { display: none; }
                    .bd-seg { height: 100%; flex: 0 1 auto; min-width: 2px; }
                    .bd-seg[data-free="true"] { flex: 1 1 auto; min-width: 0; background: transparent !important; }
                    .bd-list { display: flex; flex-direction: column; gap: 4px; }
                    .bd-row {
                        display: grid;
                        grid-template-columns: 8px minmax(0, 1fr) auto 42px;
                        align-items: center;
                        gap: 7px;
                        font-size: 11px;
                    }
                    .bd-dot { width: 8px; height: 8px; border-radius: 2px; flex: none; }
                    .bd-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--ctx-fg); }
                    .bd-row[data-free="true"] .bd-name, .bd-row[data-free="true"] .bd-pct { color: var(--ctx-muted); }
                    .bd-tokens { font-variant-numeric: tabular-nums; color: var(--ctx-muted); text-align: right; }
                    .bd-pct { font-variant-numeric: tabular-nums; font-weight: 550; text-align: right; }
                    .bd-empty { font-size: 11px; color: var(--ctx-muted); text-align: center; padding: 2px 0; }
                `;

                const card = h(
                    'section',
                    { class: 'card', id: 'ctx-card', role: 'dialog', 'aria-label': '当前窗口记忆量详情', hidden: '' },
                    h(
                        'div',
                        { class: 'card-head' },
                        h(
                            'div',
                            { class: 'card-head-left' },
                            h('span', { class: 'card-title' }, '当前窗口记忆量'),
                            h('span', { class: 'card-subhint' }, '· 换新窗口自动归零')
                        ),
                        h('span', { class: 'state-badge', id: 'card-badge' }, '全新窗口')
                    ),
                    h(
                        'div',
                        { class: 'meter-wrap', id: 'card-meter-wrap' },
                        h(
                            'div',
                            { class: 'meter-labels' },
                            h('span', { class: 'meter-words', id: 'card-words' }, '新窗口暂无历史负担'),
                            h('span', { class: 'meter-pct', id: 'card-pct' }, '0% 已用')
                        ),
                        h(
                            'div',
                            { class: 'meter-bar' },
                            h('div', { class: 'meter-fill', id: 'card-bar-fill' })
                        )
                    ),
                    h('div', { class: 'advice-box', id: 'card-advice' }, '新窗口记忆完全空白，最省额度，放心开始提问。'),
                    h(
                        'div',
                        { class: 'card-foot' },
                        h('div', { class: 'foot-row' }, h('span', { class: 'stat-label' }, '当前干活模型'), h('span', { class: 'stat-value', id: 'card-model' }, '—')),
                        h('div', { class: 'foot-row' }, h('span', { class: 'stat-label' }, 'AI 回复速度'), h('span', { class: 'stat-value', id: 'card-tps' }, '—')),
                        h('div', { class: 'foot-row' }, h('span', { class: 'stat-label' }, '历史记忆省额度'), h('span', { class: 'stat-value', id: 'card-cache' }, '—'))
                    ),
                    h(
                        'div',
                        { class: 'bd-toggle-row' },
                        h(
                            'button',
                            {
                                type: 'button',
                                class: 'bd-toggle',
                                id: 'card-breakdown-toggle',
                                'aria-expanded': 'false',
                            },
                            h('span', { id: 'bd-toggle-text' }, '查看记忆都装了啥'),
                            svgEl(
                                'svg',
                                { class: 'bd-chevron', viewBox: '0 0 12 12', 'aria-hidden': 'true' },
                                svgEl('path', {
                                    d: 'M2.5 4.5L6 8l3.5-3.5',
                                    fill: 'none',
                                    stroke: 'currentColor',
                                    'stroke-width': '1.5',
                                    'stroke-linecap': 'round',
                                    'stroke-linejoin': 'round',
                                })
                            )
                        )
                    ),
                    h(
                        'div',
                        { class: 'breakdown', id: 'card-breakdown', hidden: '' },
                        h('div', { class: 'bd-bar', id: 'bd-bar', hidden: '' }),
                        h('div', { class: 'bd-list', id: 'bd-categories' }),
                        h('div', { class: 'bd-empty', id: 'bd-note', hidden: '' }, '')
                    )
                );

                const wrap = h('div', { class: 'ctx-portal-wrap', 'data-ag-localization-skip': 'true' }, card);
                cardRoot.appendChild(styleEl);
                cardRoot.appendChild(wrap);

                cardRoot.getElementById('card-breakdown-toggle').addEventListener('click', (e) => {
                    e.stopPropagation();
                    breakdownOpen = !breakdownOpen;
                    pinnedOpen = true;
                    updateCardVisibility();
                });

                card.addEventListener('pointerenter', () => {
                    clearTimeout(closeTimer);
                });
                card.addEventListener('pointerleave', () => {
                    scheduleHoverClose();
                });
                cardRoot.addEventListener('pointerdown', (e) => e.stopPropagation());
                cardRoot.addEventListener('click', (e) => e.stopPropagation());
            }

            const mountParent = getPortalMountParent();
            if (mountParent && cardPortal.parentElement !== mountParent) {
                mountParent.appendChild(cardPortal);
            }
        }

        function createInstance(comp) {
            const host = document.createElement('div');
            host.className = RING_HOST_CLASS;
            host.setAttribute('data-ag-ctx-role', 'ring');
            host.setAttribute('data-ag-localization-skip', 'true');
            host.style.cssText = 'display:inline-flex;align-items:center;flex:0 0 auto;min-width:0;position:relative;';

            const root = host.attachShadow({ mode: 'open' });
            const styleEl = document.createElement('style');
            styleEl.textContent = `
                ${THEME_VARS_CSS}
                :host([data-compact="hidden"]) { display: none !important; }
                .trigger {
                    display: inline-flex;
                    align-items: center;
                    gap: 5px;
                    height: 25px;
                    padding: 0 8px;
                    border: 0;
                    border-radius: 999px;
                    background: var(--ctx-badge-bg);
                    color: var(--ctx-fg);
                    font: inherit;
                    font-size: 11.5px;
                    line-height: 1;
                    cursor: pointer;
                    user-select: none;
                    white-space: nowrap;
                    transition: background-color 140ms ease, color 140ms ease;
                }
                .trigger:hover,
                .trigger[aria-expanded="true"] {
                    background: var(--ctx-pill-hover);
                }
                .trigger:active { background: var(--ctx-pill-active); }
                :host([data-compact="icon"]) .mem-prefix { display: none; }
                .mem-dot {
                    width: 6.5px;
                    height: 6.5px;
                    border-radius: 50%;
                    background: var(--ctx-tone);
                    flex: none;
                }
                .pct-text {
                    font-variant-numeric: tabular-nums;
                    font-weight: 550;
                    color: var(--ctx-fg);
                }
                :host([data-level="warn"]) .pct-text { color: var(--ctx-warn); }
                :host([data-level="danger"]) .pct-text { color: var(--ctx-danger); }
            `;

            const trigger = h(
                'button',
                { type: 'button', class: 'trigger', id: 'ctx-trigger', 'aria-label': '当前窗口记忆量', 'aria-expanded': 'false' },
                h('span', { class: 'mem-dot', 'aria-hidden': 'true' }),
                h('span', { class: 'pct-text' }, h('span', { class: 'mem-prefix', id: 'mini-prefix' }, '记忆 '), h('span', { id: 'mini-pct' }, '0%'))
            );
            const wrap = h('div', { class: 'ctx-wrap', 'data-ag-localization-skip': 'true' }, trigger);
            root.appendChild(styleEl);
            root.appendChild(wrap);

            // 左下角紧邻模型选择器的「手机电池 + 额度%」胶囊（替代原重复的 t/s 按钮）
            const speedHost = document.createElement('div');
            speedHost.className = SPEED_HOST_CLASS;
            speedHost.setAttribute('data-ag-ctx-role', 'quota');
            speedHost.setAttribute('data-ag-localization-skip', 'true');
            speedHost.setAttribute('data-theme', detectDarkTheme(comp.box) ? 'dark' : 'light');

            const speedRoot = speedHost.attachShadow({ mode: 'open' });
            const speedStyle = document.createElement('style');
            speedStyle.textContent = `
                :host {
                    display: inline-flex;
                    align-items: center;
                    flex: 0 0 auto;
                    margin: 0 2px 0 3px;
                    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
                    --qt-hover: rgba(255, 255, 255, 0.08);
                    --qt-bg: rgba(255, 255, 255, 0.05);
                }
                :host([data-theme="light"]) {
                    --qt-hover: rgba(15, 23, 42, 0.07);
                    --qt-bg: rgba(15, 23, 42, 0.045);
                }
                :host([data-compact="hidden"]) { display: none; }
                .quota-pill {
                    appearance: none;
                    border: none;
                    margin: 0;
                    background: var(--qt-bg);
                    display: inline-flex;
                    align-items: center;
                    gap: 4.5px;
                    height: 23px;
                    padding: 0 7px;
                    border-radius: 999px;
                    cursor: pointer;
                    font: inherit;
                    font-size: 11.5px;
                    line-height: 1;
                    white-space: nowrap;
                    transition: background-color 140ms ease;
                }
                .quota-pill:hover {
                    background: var(--qt-hover);
                }
            `;

            const speedTrigger = h('button', {
                type: 'button',
                class: 'quota-pill',
                id: 'quota-trigger',
                'aria-label': '当前模型剩余额度',
            });
            const speedWrap = h('div', { class: 'ctx-speed-wrap', 'data-ag-localization-skip': 'true' }, speedTrigger);
            speedRoot.appendChild(speedStyle);
            speedRoot.appendChild(speedWrap);

            const inst = {
                box: comp.box,
                comp,
                host,
                root,
                speedHost,
                speedRoot,
                selectedProfile: null,
                selectedRawText: '',
                conversationId: null,
                latestPayload: null,
                lastFetchAt: 0,
                lastToolbarWidth: -1,
                lastDarkTheme: null,
                isFetching: false,
                fetchEpoch: 0,
                resizeObserver: null,
                modelBtnObserver: null,
                observedModelBtn: null,
            };

            bindCardTrigger(inst, trigger);
            root.addEventListener('pointerdown', (e) => e.stopPropagation());
            root.addEventListener('click', (e) => e.stopPropagation());

            // 点击左侧额度电池直接打开模型选择菜单（不再弹出重复的上下文卡片）
            speedTrigger.addEventListener('click', (e) => {
                e.stopPropagation();
                void refreshQuotas(true);
                if (inst.comp && inst.comp.modelBtn && inst.comp.modelBtn.isConnected) {
                    inst.comp.modelBtn.click();
                }
            });
            speedRoot.addEventListener('pointerdown', (e) => e.stopPropagation());

            return inst;
        }

        function translateModelControlTextNodes(rootEl, isTriggerBtn = false) {
            if (!rootEl) return null;
            let detectedProfile = null;
            let fullRaw = '';
            const walker = document.createTreeWalker(rootEl, NodeFilter.SHOW_TEXT);
            const textNodes = [];
            let n;
            while ((n = walker.nextNode())) {
                if (n.parentElement && n.parentElement.closest('[data-ag-localization-skip="true"]')) continue;
                textNodes.push(n);
            }

            for (const tn of textNodes) {
                const raw = tn.nodeValue || '';
                const trimmed = raw.trim();
                if (!trimmed) continue;
                fullRaw += ' ' + trimmed;

                // 1. 匹配主模型名称（追加 · 中文定位）
                const rowProf = matchModelProfileByRowText(trimmed);
                if (rowProf) {
                    if (!detectedProfile) detectedProfile = rowProf;
                    if (!trimmed.includes('·')) {
                        const base = rowProf.baseName || trimmed;
                        const nextVal = raw.replace(trimmed, `${base} · ${rowProf.tag}`);
                        if (tn.nodeValue !== nextVal) tn.nodeValue = nextVal;
                    }
                    continue;
                }

                // 触发器按钮中可能出现 "Gemini 4 Carbon (Medium)" 或带后缀组合
                if (isTriggerBtn) {
                    const anyProf = matchModelProfileAnywhere(trimmed);
                    if (anyProf) {
                        if (!detectedProfile) detectedProfile = anyProf;
                        const formatted = formatFriendlyModelName(trimmed);
                        if (formatted && formatted !== trimmed) {
                            const nextVal = raw.replace(trimmed, formatted);
                            if (tn.nodeValue !== nextVal) tn.nodeValue = nextVal;
                        }
                        continue;
                    }
                }

                // 2. 编排器副标签如 "Gemini 4 Neon High" -> "Gemini 4 Neon 高"
                const subModelEffort = trimmed.match(/^(Gemini\s+4\s+\w+|Claude\s+\w+(?:\s+[\d.]+)?)\s+(Minimal|Low|Medium|High|XHigh|Max)$/i);
                if (subModelEffort) {
                    const effCn = EFFORT_WORD_MAP[subModelEffort[2].toLowerCase()];
                    if (effCn) {
                        const nextVal = raw.replace(trimmed, `${subModelEffort[1]} ${effCn}`);
                        if (tn.nodeValue !== nextVal) tn.nodeValue = nextVal;
                    }
                    continue;
                }

                // 3. 思考深度与 New 徽标单词（仅在模型选择器与子菜单内生效）
                const lowKey = trimmed.toLowerCase();
                if (Object.prototype.hasOwnProperty.call(EFFORT_WORD_MAP, lowKey)) {
                    const cnWord = EFFORT_WORD_MAP[lowKey];
                    const nextVal = raw.replace(trimmed, cnWord);
                    if (tn.nodeValue !== nextVal) tn.nodeValue = nextVal;
                    continue;
                }
                const parenMatch = trimmed.match(/^\((Minimal|Low|Medium|High|XHigh|Max)\)$/i);
                if (parenMatch) {
                    const cnWord = EFFORT_WORD_MAP[parenMatch[1].toLowerCase()];
                    if (cnWord) {
                        const nextVal = raw.replace(trimmed, `(${cnWord})`);
                        if (tn.nodeValue !== nextVal) tn.nodeValue = nextVal;
                    }
                }
            }

            if (!detectedProfile && fullRaw) {
                detectedProfile = matchModelProfileAnywhere(fullRaw);
            }
            return { profile: detectedProfile, rawText: fullRaw.trim() };
        }

        function enhanceComposerModelBtn(inst) {
            const btn = inst && inst.comp ? inst.comp.modelBtn : null;
            if (!btn || !btn.isConnected) return;

            if (inst.observedModelBtn !== btn) {
                if (inst.modelBtnObserver) inst.modelBtnObserver.disconnect();
                inst.observedModelBtn = btn;
                inst.modelBtnObserver = new MutationObserver(() => {
                    const res = translateModelControlTextNodes(btn, true);
                    inst.selectedProfile = res ? res.profile : null;
                    inst.selectedRawText = res ? res.rawText : '';
                    renderToolbarQuotaPill(inst);
                });
                inst.modelBtnObserver.observe(btn, {
                    childList: true,
                    subtree: true,
                    characterData: true,
                });
            }

            const res = translateModelControlTextNodes(btn, true);
            inst.selectedProfile = res ? res.profile : null;
            inst.selectedRawText = res ? res.rawText : '';
            renderToolbarQuotaPill(inst);
        }

        function renderToolbarQuotaPill(inst) {
            if (!inst || !inst.speedRoot || !inst.speedHost) return;
            const dark = detectDarkTheme(inst.box);
            inst.speedHost.setAttribute('data-theme', dark ? 'dark' : 'light');
            const btnEl = inst.speedRoot.getElementById('quota-trigger');
            if (!btnEl) return;

            let prof = inst.selectedProfile;
            if (!prof && inst.latestPayload && inst.latestPayload.context && inst.latestPayload.context.model) {
                prof = matchModelProfileAnywhere(inst.latestPayload.context.model);
            }
            if (!prof) prof = MODEL_PROFILES[1]; // 默认回退主力组展示
            const qInfo = resolveQuotaForProfile(prof, inst.selectedRawText);
            renderBatteryDom(btnEl, qInfo, dark, true);
        }

        // 从「查看用量」面板 DOM 被动同步百分比（双保险兜底）
        function syncQuotaFromUsagePopupDom(popupEl) {
            const text = getBoundedText(popupEl, 1200);
            if (!text || (!text.includes('配额') && !/limit|left|剩余/i.test(text))) return;
            let changed = false;
            const parseGroupBlock = (el) => {
                const t = getBoundedText(el, 400);
                const isGemini = /Gemini/i.test(t);
                const isClaude = /Claude/i.test(t);
                if (!isGemini && !isClaude) return;
                const pctMatches = Array.from(t.matchAll(/(\d{1,3})\s*%\s*(?:剩余|left)/gi)).map((m) => Number(m[1]));
                if (pctMatches.length === 0) return;
                const minPct = Math.max(0, Math.min(100, Math.min(...pctMatches)));
                const gk = isGemini ? 'gemini' : 'claude';
                const prev = quotaState.groups[gk];
                if (!prev || prev.pct !== minPct) {
                    quotaState.groups[gk] = {
                        pct: minPct,
                        fiveHourPct: pctMatches[0] ?? minPct,
                        weeklyPct: pctMatches[1] ?? (prev ? prev.weeklyPct : null),
                        resetMs: prev ? prev.resetMs : null,
                    };
                    changed = true;
                }
            };
            const blocks = popupEl.querySelectorAll('div, section, li');
            for (const b of blocks) {
                if (b.children.length >= 1 && b.offsetHeight > 24 && b.offsetHeight < 260) {
                    parseGroupBlock(b);
                }
            }
            if (changed) refreshAllQuotaBadges();
        }

        function countPrimaryModelNodes(el) {
            let count = 0;
            const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
            let cur;
            while ((cur = walker.nextNode())) {
                if (cur.parentElement && cur.parentElement.closest('[data-ag-localization-skip="true"]')) continue;
                const t = (cur.nodeValue || '').trim();
                if (t && matchModelProfileByRowText(t)) {
                    count++;
                    if (count >= 2) return count;
                }
            }
            return count;
        }

        function findRowContainerForModelTextNode(tn, menuRoot) {
            let roleHit = null;
            let singleModelTop = null;
            let cur = tn.parentElement;
            for (let depth = 0; depth < 7 && cur && cur !== menuRoot && menuRoot.contains(cur); depth++) {
                const role = (cur.getAttribute('role') || '').toLowerCase();
                const tag = cur.tagName ? cur.tagName.toUpperCase() : '';
                if (role === 'menuitem' || role === 'menuitemradio' || role === 'option' || tag === 'BUTTON') {
                    if (countPrimaryModelNodes(cur) === 1) {
                        roleHit = cur;
                    }
                }
                if (countPrimaryModelNodes(cur) === 1 && cur.offsetHeight <= 104) {
                    singleModelTop = cur;
                } else if (countPrimaryModelNodes(cur) >= 2) {
                    break;
                }
                cur = cur.parentElement;
            }
            return roleHit || singleModelTop;
        }

        function enhanceOpenModelMenus() {
            ensureGlobalModelStyles();
            const dark = detectDarkTheme(document.body);
            const popups = new Set();
            const selectors = '[role="menu"], [role="listbox"], [data-radix-popper-content-wrapper], [data-radix-menu-content]';
            for (const el of document.querySelectorAll(selectors)) {
                if (!el.closest('[data-testid="conversation-view"]') && !el.closest('[data-ag-localization-skip="true"]') && isVisible(el)) {
                    popups.add(el);
                }
            }
            if (document.body) {
                for (const ch of document.body.children) {
                    if (ch.id === CARD_PORTAL_ID || ch.hasAttribute('data-ag-localization-skip')) continue;
                    if (!isVisible(ch)) continue;
                    const pos = getComputedStyle(ch).position;
                    if ((pos === 'fixed' || pos === 'absolute') && !ch.querySelector('[data-testid="conversation-view"]')) {
                        popups.add(ch);
                    }
                }
            }

            let sawModelMenu = false;
            for (const popup of popups) {
                const txt = getBoundedText(popup, 1000);
                if (!txt) continue;

                // 1. 思考深度子菜单汉化 (Low / Medium / High)
                if (txt.includes('思考深度') || /Thinking effort/i.test(txt)) {
                    translateModelControlTextNodes(popup, false);
                    continue;
                }

                // 2. 查看用量详情子菜单被动同步
                if (txt.includes('5 小时配额') || txt.includes('每周配额') || /Five Hour Limit|Weekly Limit|%\s*(?:left|剩余)/i.test(txt)) {
                    syncQuotaFromUsagePopupDom(popup);
                }

                // 3. 主模型选择菜单增强
                const isModelMenu = txt.includes('查看用量') || /View Usage/i.test(txt)
                    || (/Gemini\s+4/i.test(txt) && /Claude/i.test(txt));
                if (!isModelMenu) continue;
                sawModelMenu = true;

                const menuBox = popup.querySelector('[role="menu"], [role="listbox"]') || popup;
                if (!menuBox.classList.contains('ag-model-menu-wide')) {
                    menuBox.classList.add('ag-model-menu-wide');
                }

                // 收集菜单中所有主模型文本节点并定位各自的行容器
                const rowEntries = [];
                const seenRows = new Set();
                const walker = document.createTreeWalker(menuBox, NodeFilter.SHOW_TEXT);
                let tn;
                while ((tn = walker.nextNode())) {
                    if (tn.parentElement && tn.parentElement.closest('[data-ag-localization-skip="true"]')) continue;
                    const t = (tn.nodeValue || '').trim();
                    const prof = matchModelProfileByRowText(t);
                    if (!prof) continue;
                    const rowEl = findRowContainerForModelTextNode(tn, menuBox);
                    if (!rowEl || seenRows.has(rowEl)) continue;
                    seenRows.add(rowEl);
                    rowEntries.push({ rowEl, prof });
                }

                for (const { rowEl, prof } of rowEntries) {
                    const rowRes = translateModelControlTextNodes(rowEl, false);
                    const rowRawText = rowRes ? rowRes.rawText : '';

                    // 若行内只有单个全宽 flex 包裹器，则挂载在其内部以对齐右侧箭头/对勾
                    let flexTarget = rowEl;
                    const nativeKids = Array.from(rowEl.children).filter((c) => !c.hasAttribute('data-ag-localization-skip'));
                    if (nativeKids.length === 1) {
                        const onlyKid = nativeKids[0];
                        const kcs = getComputedStyle(onlyKid);
                        if ((kcs.display === 'flex' || kcs.display === 'inline-flex') && countPrimaryModelNodes(onlyKid) === 1) {
                            rowEl.style.height = 'auto';
                            flexTarget = onlyKid;
                        }
                    }

                    if (!flexTarget.classList.contains('ag-model-row-flex')) {
                        flexTarget.classList.add('ag-model-row-flex');
                    }

                    // 确保原有末尾箭头/对勾排在电池右侧 (order: 2)
                    const origChildren = Array.from(flexTarget.children).filter((c) => !c.hasAttribute('data-ag-localization-skip'));
                    if (origChildren.length >= 2) {
                        const lastOrig = origChildren[origChildren.length - 1];
                        if (lastOrig && lastOrig.offsetWidth <= 32) {
                            lastOrig.style.order = '2';
                        }
                    }

                    let batEl = flexTarget.querySelector(':scope > .ag-model-row-battery');
                    if (!batEl) {
                        batEl = h('span', { class: 'ag-model-row-battery', 'data-ag-localization-skip': 'true' });
                        flexTarget.appendChild(batEl);
                    }
                    const qInfo = resolveQuotaForProfile(prof, rowRawText);
                    renderBatteryDom(batEl, qInfo, dark, true);

                    let subEl = flexTarget.querySelector(':scope > .ag-model-row-sub');
                    if (!subEl) {
                        subEl = h('div', { class: 'ag-model-row-sub', 'data-ag-localization-skip': 'true' }, prof.desc);
                        flexTarget.appendChild(subEl);
                    } else if (subEl.textContent !== prof.desc) {
                        subEl.textContent = prof.desc;
                    }
                }
            }

            if (sawModelMenu) {
                void refreshQuotas(false);
            }
        }

        let sidebarQuotaHost = null;
        let sidebarQuotaRoot = null;
        let sidebarQuotaPortal = null;
        let sidebarQuotaPortalRoot = null;
        let sidebarQuotaPinned = false;
        let sidebarQuotaHover = false;
        let sidebarQuotaHoverTimer = null;
        let sidebarQuotaCloseTimer = null;

        function formatCompactResetTime(resetMs) {
            if (typeof resetMs !== 'number' || !Number.isFinite(resetMs)) return '—';
            const diffSec = Math.round((resetMs - Date.now()) / 1000);
            if (diffSec <= 0) return '即将刷新';
            if (diffSec < 60) return '不到1分后';
            const mins = Math.floor(diffSec / 60);
            if (mins < 60) return `${mins}分钟后`;
            const hours = Math.floor(mins / 60);
            const remMins = mins % 60;
            if (hours < 24) {
                return remMins > 0 ? `${hours}小时${remMins}分后` : `${hours}小时后`;
            }
            try {
                const d = new Date(resetMs);
                const mo = d.getMonth() + 1;
                const da = d.getDate();
                const hh = String(d.getHours()).padStart(2, '0');
                const mm = String(d.getMinutes()).padStart(2, '0');
                return `${mo}月${da}日 ${hh}:${mm}`;
            } catch {
                const days = Math.floor(hours / 24);
                return `${days}天后`;
            }
        }

        function buildSidebarQuotaRows() {
            const rows = [];
            const pushRow = (label, hit) => {
                if (!hit || typeof hit.pct !== 'number') return;
                rows.push({
                    label,
                    pct: Math.max(0, Math.min(100, Math.round(hit.pct))),
                    fiveHourPct: hit.fiveHourPct ?? null,
                    weeklyPct: hit.weeklyPct ?? null,
                    resetMs: hit.resetMs ?? null,
                });
            };

            const geminiPro = quotaState.models.neon || quotaState.models.carbon || quotaState.groups.gemini;
            const geminiLight = quotaState.models.hydrogen;
            const claudeGroup = quotaState.groups.claude || quotaState.models.sonnet || quotaState.models.opus;
            const otherGroup = quotaState.groups.other;

            pushRow('Gemini 4 旗舰', geminiPro);
            if (geminiLight && geminiLight !== geminiPro) {
                pushRow('Gemini 4 轻量', geminiLight);
            }
            pushRow('Claude 系列', claudeGroup);
            if (otherGroup) {
                pushRow('其他模型', otherGroup);
            }
            return rows;
        }

        function buildSidebarQuotaRowTitle(row) {
            const parts = [`${row.label} 剩余 ${row.pct}%`];
            if (row.fiveHourPct !== null) parts.push(`5小时限额剩余 ${row.fiveHourPct}%`);
            if (row.weeklyPct !== null) parts.push(`每周限额剩余 ${row.weeklyPct}%`);
            const resetTip = formatResetCountdown(row.resetMs);
            if (resetTip) parts.push(resetTip);
            return parts.join(' · ');
        }

        function ensureSidebarQuotaTrigger() {
            if (sidebarQuotaHost && sidebarQuotaRoot) return;
            sidebarQuotaHost = document.createElement('div');
            sidebarQuotaHost.setAttribute('data-ag-localization-skip', 'true');
            sidebarQuotaHost.style.cssText = 'display:block;width:100%;margin:0;padding:0;';
            sidebarQuotaRoot = sidebarQuotaHost.attachShadow({ mode: 'open' });

            const st = document.createElement('style');
            st.textContent = `
                :host { all: initial; display: block; width: 100%; font-family: inherit; }
                .sq-btn {
                    all: unset;
                    box-sizing: border-box;
                    width: 100%;
                    display: flex;
                    align-items: center;
                    justify-content: space-between;
                    gap: 8px;
                    padding: 6px 8px;
                    border-radius: 6px;
                    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Microsoft YaHei", sans-serif;
                    font-size: 13px;
                    line-height: 18px;
                    cursor: pointer;
                    color: var(--sq-fg, #374151);
                    transition: background-color .14s ease, color .14s ease;
                    user-select: none;
                }
                .sq-btn:hover, .sq-btn[aria-expanded="true"] {
                    background: var(--sq-hover, rgba(0, 0, 0, 0.05));
                }
                :host([data-theme="dark"]) .sq-btn {
                    color: var(--sq-fg-dark, #d1d5db);
                }
                :host([data-theme="dark"]) .sq-btn:hover,
                :host([data-theme="dark"]) .sq-btn[aria-expanded="true"] {
                    background: var(--sq-hover-dark, rgba(255, 255, 255, 0.08));
                }
                .sq-left {
                    display: inline-flex;
                    align-items: center;
                    gap: 8px;
                    min-width: 0;
                }
                .sq-icon {
                    width: 16px;
                    height: 16px;
                    flex: none;
                    opacity: .82;
                }
                .sq-title {
                    white-space: nowrap;
                    overflow: hidden;
                    text-overflow: ellipsis;
                }
                .sq-right {
                    display: inline-flex;
                    align-items: center;
                    gap: 5px;
                    flex: none;
                    font-size: 12px;
                }
                .sq-pct {
                    font-weight: 600;
                    font-variant-numeric: tabular-nums;
                }
                .sq-chevron {
                    width: 14px;
                    height: 14px;
                    opacity: .65;
                    transition: transform .16s ease;
                }
                .sq-btn[aria-expanded="true"] .sq-chevron {
                    transform: rotate(180deg);
                }
            `;

            const btn = document.createElement('button');
            btn.type = 'button';
            btn.id = 'sq-trigger';
            btn.className = 'sq-btn';
            btn.setAttribute('aria-expanded', 'false');

            const left = document.createElement('span');
            left.className = 'sq-left';
            const iconSvg = svgEl(
                'svg',
                { class: 'sq-icon', viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': '1.8', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' },
                svgEl('circle', { cx: '12', cy: '12', r: '9' }),
                svgEl('path', { d: 'M12 7v5l3 2' })
            );
            const titleEl = document.createElement('span');
            titleEl.className = 'sq-title';
            titleEl.textContent = '剩余用量';
            left.appendChild(iconSvg);
            left.appendChild(titleEl);

            const right = document.createElement('span');
            right.className = 'sq-right';
            const pctEl = document.createElement('span');
            pctEl.id = 'sq-min-pct';
            pctEl.className = 'sq-pct';
            pctEl.textContent = '--%';
            const chevSvg = svgEl(
                'svg',
                { class: 'sq-chevron', viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': '2', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' },
                svgEl('path', { d: 'm6 9 6 6 6-6' })
            );
            right.appendChild(pctEl);
            right.appendChild(chevSvg);

            btn.appendChild(left);
            btn.appendChild(right);
            sidebarQuotaRoot.appendChild(st);
            sidebarQuotaRoot.appendChild(btn);

            btn.addEventListener('pointerenter', () => {
                clearTimeout(sidebarQuotaCloseTimer);
                if (sidebarQuotaPinned) return;
                sidebarQuotaHoverTimer = setTimeout(() => {
                    sidebarQuotaHover = true;
                    updateSidebarQuotaVisibility();
                }, 180);
            });
            btn.addEventListener('pointerleave', () => {
                clearTimeout(sidebarQuotaHoverTimer);
                scheduleSidebarQuotaClose();
            });
            btn.addEventListener('click', (e) => {
                e.stopPropagation();
                clearTimeout(sidebarQuotaHoverTimer);
                clearTimeout(sidebarQuotaCloseTimer);
                sidebarQuotaPinned = !sidebarQuotaPinned;
                if (!sidebarQuotaPinned) sidebarQuotaHover = false;
                if (sidebarQuotaPinned) void refreshQuotas(false);
                updateSidebarQuotaVisibility();
            });
        }

        function ensureSidebarQuotaPortal() {
            if (sidebarQuotaPortal && sidebarQuotaPortalRoot) return;
            sidebarQuotaPortal = document.createElement('div');
            sidebarQuotaPortal.setAttribute('data-ag-localization-skip', 'true');
            sidebarQuotaPortal.style.cssText = 'position:fixed;inset:0;pointer-events:none;z-index:2147483645;';
            sidebarQuotaPortalRoot = sidebarQuotaPortal.attachShadow({ mode: 'open' });

            const st = document.createElement('style');
            st.textContent = `
                :host { all: initial; }
                .sq-card {
                    position: fixed;
                    pointer-events: auto;
                    box-sizing: border-box;
                    min-width: 236px;
                    max-width: 296px;
                    padding: 8px;
                    border-radius: 12px;
                    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Microsoft YaHei", sans-serif;
                    font-size: 13px;
                    line-height: 18px;
                    background: #ffffff;
                    color: #1f2937;
                    border: 1px solid rgba(15, 23, 42, 0.1);
                    box-shadow: 0 10px 28px rgba(15, 23, 42, 0.14), 0 2px 6px rgba(15, 23, 42, 0.06);
                    user-select: none;
                }
                .sq-card[hidden] { display: none !important; }
                :host([data-theme="dark"]) .sq-card {
                    background: #1e2025;
                    color: #e5e7eb;
                    border-color: rgba(255, 255, 255, 0.12);
                    box-shadow: 0 12px 32px rgba(0, 0, 0, 0.45);
                }
                .sq-head {
                    display: flex;
                    align-items: center;
                    justify-content: space-between;
                    padding: 4px 8px 8px;
                    font-weight: 600;
                    font-size: 13px;
                    color: inherit;
                }
                .sq-head-left {
                    display: inline-flex;
                    align-items: center;
                    gap: 7px;
                }
                .sq-head-icon {
                    width: 15px;
                    height: 15px;
                    opacity: .8;
                }
                .sq-head-chev {
                    width: 14px;
                    height: 14px;
                    opacity: .6;
                    transform: rotate(180deg);
                }
                .sq-rows {
                    display: flex;
                    flex-direction: column;
                    gap: 2px;
                }
                .sq-row {
                    display: flex;
                    align-items: center;
                    justify-content: space-between;
                    gap: 10px;
                    padding: 6px 8px;
                    border-radius: 8px;
                    transition: background-color .12s ease;
                }
                .sq-row:hover {
                    background: rgba(15, 23, 42, 0.05);
                }
                :host([data-theme="dark"]) .sq-row:hover {
                    background: rgba(255, 255, 255, 0.07);
                }
                .sq-row-name {
                    color: inherit;
                    white-space: nowrap;
                    overflow: hidden;
                    text-overflow: ellipsis;
                }
                .sq-row-meta {
                    display: inline-flex;
                    align-items: center;
                    gap: 8px;
                    flex: none;
                    font-variant-numeric: tabular-nums;
                }
                .sq-row-pct {
                    font-weight: 600;
                    font-size: 12.5px;
                }
                .sq-row-time {
                    font-size: 12px;
                    color: #6b7280;
                }
                :host([data-theme="dark"]) .sq-row-time {
                    color: #9ca3af;
                }
                .sq-empty {
                    padding: 8px;
                    font-size: 12px;
                    color: #6b7280;
                    text-align: center;
                }
                :host([data-theme="dark"]) .sq-empty {
                    color: #9ca3af;
                }
                .sq-sep {
                    height: 1px;
                    margin: 6px 4px;
                    background: rgba(15, 23, 42, 0.08);
                }
                :host([data-theme="dark"]) .sq-sep {
                    background: rgba(255, 255, 255, 0.1);
                }
                .sq-foot {
                    all: unset;
                    box-sizing: border-box;
                    width: 100%;
                    display: flex;
                    align-items: center;
                    justify-content: space-between;
                    gap: 8px;
                    padding: 6px 8px;
                    border-radius: 8px;
                    font-size: 12px;
                    color: #6b7280;
                    cursor: pointer;
                    transition: background-color .12s ease, color .12s ease;
                }
                .sq-foot:hover {
                    background: rgba(15, 23, 42, 0.05);
                    color: #111827;
                }
                :host([data-theme="dark"]) .sq-foot {
                    color: #9ca3af;
                }
                :host([data-theme="dark"]) .sq-foot:hover {
                    background: rgba(255, 255, 255, 0.07);
                    color: #f3f4f6;
                }
                .sq-foot-action {
                    font-weight: 500;
                }
            `;

            const card = document.createElement('div');
            card.id = 'sq-card';
            card.className = 'sq-card';
            card.hidden = true;

            const head = document.createElement('div');
            head.className = 'sq-head';
            const headLeft = document.createElement('span');
            headLeft.className = 'sq-head-left';
            headLeft.appendChild(svgEl(
                'svg',
                { class: 'sq-head-icon', viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': '1.8', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' },
                svgEl('circle', { cx: '12', cy: '12', r: '9' }),
                svgEl('path', { d: 'M12 7v5l3 2' })
            ));
            const headTitle = document.createElement('span');
            headTitle.textContent = '剩余用量';
            headLeft.appendChild(headTitle);
            head.appendChild(headLeft);
            head.appendChild(svgEl(
                'svg',
                { class: 'sq-head-chev', viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': '2', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' },
                svgEl('path', { d: 'm6 9 6 6 6-6' })
            ));

            const rowsWrap = document.createElement('div');
            rowsWrap.id = 'sq-rows';
            rowsWrap.className = 'sq-rows';

            const sep = document.createElement('div');
            sep.className = 'sq-sep';

            const foot = document.createElement('button');
            foot.type = 'button';
            foot.id = 'sq-foot';
            foot.className = 'sq-foot';
            const footStatus = document.createElement('span');
            footStatus.id = 'sq-foot-status';
            const footAction = document.createElement('span');
            footAction.id = 'sq-foot-action';
            footAction.className = 'sq-foot-action';
            footAction.textContent = '点击刷新';
            foot.appendChild(footStatus);
            foot.appendChild(footAction);

            card.appendChild(head);
            card.appendChild(rowsWrap);
            card.appendChild(sep);
            card.appendChild(foot);

            sidebarQuotaPortalRoot.appendChild(st);
            sidebarQuotaPortalRoot.appendChild(card);

            card.addEventListener('pointerdown', (e) => e.stopPropagation());
            card.addEventListener('pointerenter', () => {
                clearTimeout(sidebarQuotaCloseTimer);
            });
            card.addEventListener('pointerleave', () => {
                scheduleSidebarQuotaClose();
            });
            foot.addEventListener('click', (e) => {
                e.stopPropagation();
                footAction.textContent = '刷新中...';
                void refreshQuotas(true).finally(() => {
                    renderSidebarQuotaTrigger();
                    renderSidebarQuotaPortal();
                });
            });

            (document.body || document.documentElement).appendChild(sidebarQuotaPortal);
        }

        function scheduleSidebarQuotaClose() {
            clearTimeout(sidebarQuotaCloseTimer);
            sidebarQuotaCloseTimer = setTimeout(() => {
                sidebarQuotaHover = false;
                updateSidebarQuotaVisibility();
            }, 180);
        }

        function renderSidebarQuotaTrigger() {
            if (!sidebarQuotaHost || !sidebarQuotaRoot || !sidebarQuotaHost.isConnected) return;
            const dark = detectDarkTheme(sidebarQuotaHost);
            sidebarQuotaHost.setAttribute('data-theme', dark ? 'dark' : 'light');
            const rows = buildSidebarQuotaRows();
            const minPct = rows.length > 0 ? Math.min(...rows.map((r) => r.pct)) : null;
            const pctEl = sidebarQuotaRoot.getElementById('sq-min-pct');
            if (pctEl) {
                pctEl.textContent = minPct !== null ? `${minPct}%` : '--%';
                pctEl.style.color = getBatteryColor(minPct, dark);
            }
        }

        function renderSidebarQuotaPortal() {
            if (!sidebarQuotaPortal || !sidebarQuotaPortalRoot) return;
            const dark = detectDarkTheme(sidebarQuotaHost);
            sidebarQuotaPortal.setAttribute('data-theme', dark ? 'dark' : 'light');

            const rowsWrap = sidebarQuotaPortalRoot.getElementById('sq-rows');
            const footStatus = sidebarQuotaPortalRoot.getElementById('sq-foot-status');
            const footAction = sidebarQuotaPortalRoot.getElementById('sq-foot-action');
            if (!rowsWrap || !footStatus || !footAction) return;

            const rows = buildSidebarQuotaRows();
            rowsWrap.textContent = '';

            if (rows.length === 0) {
                const empty = document.createElement('div');
                empty.className = 'sq-empty';
                empty.textContent = quotaState.isFetching ? '正在读取配额数据...' : '暂无配额数据，可点击下方刷新';
                rowsWrap.appendChild(empty);
                footStatus.textContent = '等待同步配额';
            } else {
                for (const row of rows) {
                    const rowEl = document.createElement('div');
                    rowEl.className = 'sq-row';
                    rowEl.title = buildSidebarQuotaRowTitle(row);

                    const nameEl = document.createElement('span');
                    nameEl.className = 'sq-row-name';
                    nameEl.textContent = row.label;

                    const metaEl = document.createElement('span');
                    metaEl.className = 'sq-row-meta';
                    const pctEl = document.createElement('span');
                    pctEl.className = 'sq-row-pct';
                    pctEl.textContent = `${row.pct}%`;
                    pctEl.style.color = getBatteryColor(row.pct, dark);

                    const timeEl = document.createElement('span');
                    timeEl.className = 'sq-row-time';
                    timeEl.textContent = formatCompactResetTime(row.resetMs);

                    metaEl.appendChild(pctEl);
                    metaEl.appendChild(timeEl);
                    rowEl.appendChild(nameEl);
                    rowEl.appendChild(metaEl);
                    rowsWrap.appendChild(rowEl);
                }
                const minPct = Math.min(...rows.map((r) => r.pct));
                footStatus.textContent = minPct <= 20
                    ? '部分配额告急'
                    : (minPct <= 50 ? '部分配额偏低' : '5小时窗口正常');
            }
            footAction.textContent = quotaState.isFetching ? '刷新中...' : '点击刷新';
        }

        function positionSidebarQuotaPortal() {
            if (!sidebarQuotaPortalRoot || !sidebarQuotaHost || !sidebarQuotaHost.isConnected) return;
            const card = sidebarQuotaPortalRoot.getElementById('sq-card');
            if (!card || card.hidden) return;
            const rect = sidebarQuotaHost.getBoundingClientRect();
            const vw = window.innerWidth;
            const vh = window.innerHeight;
            const width = Math.max(rect.width, 236);
            card.style.width = `${Math.min(width, 296)}px`;
            const cardRect = card.getBoundingClientRect();
            const left = Math.max(8, Math.min(rect.left, vw - cardRect.width - 8));
            const top = Math.max(8, rect.top - cardRect.height - 6);
            card.style.left = `${Math.round(left)}px`;
            card.style.top = `${Math.round(Math.min(top, vh - cardRect.height - 8))}px`;
        }

        function updateSidebarQuotaVisibility() {
            ensureSidebarQuotaPortal();
            const card = sidebarQuotaPortalRoot ? sidebarQuotaPortalRoot.getElementById('sq-card') : null;
            if (!card) return;
            const canShow = Boolean(sidebarQuotaHost && sidebarQuotaHost.isConnected && isVisible(sidebarQuotaHost));
            const open = Boolean((sidebarQuotaPinned || sidebarQuotaHover) && canShow);
            if (sidebarQuotaRoot) {
                const btn = sidebarQuotaRoot.getElementById('sq-trigger');
                if (btn) btn.setAttribute('aria-expanded', String(open));
            }
            card.hidden = !open;
            if (open) {
                renderSidebarQuotaPortal();
                positionSidebarQuotaPortal();
            }
        }

        function closeSidebarQuota() {
            sidebarQuotaPinned = false;
            sidebarQuotaHover = false;
            updateSidebarQuotaVisibility();
        }

        function findSidebarSettingsButton() {
            const direct = document.querySelector('[data-testid="settings-button"]');
            if (direct && isVisible(direct)) return direct;
            const vh = window.innerHeight || 0;
            const candidates = document.querySelectorAll('button, [role="button"]');
            for (const el of candidates) {
                if (!isVisible(el)) continue;
                const rect = el.getBoundingClientRect();
                if (rect.left > 360 || (vh > 0 && rect.bottom < vh - 180)) continue;
                const txt = getBoundedText(el, 40).trim();
                if (txt === '设置' || txt === 'Settings') return el;
            }
            return null;
        }

        function syncSidebarQuotaMount() {
            try {
                const settingsBtn = findSidebarSettingsButton();
                if (!settingsBtn) {
                    if (sidebarQuotaHost && sidebarQuotaHost.isConnected) sidebarQuotaHost.remove();
                    closeSidebarQuota();
                    return;
                }
                const parent = settingsBtn.parentElement;
                if (!parent) return;
                let container = parent;
                let beforeNode = settingsBtn;
                if (!parent.classList.contains('flex-col') && parent.parentElement && parent.parentElement.classList.contains('flex-col')) {
                    container = parent.parentElement;
                    beforeNode = parent;
                }
                ensureSidebarQuotaTrigger();
                if (sidebarQuotaHost.parentElement !== container || sidebarQuotaHost.nextElementSibling !== beforeNode) {
                    container.insertBefore(sidebarQuotaHost, beforeNode);
                }
                renderSidebarQuotaTrigger();
                if (sidebarQuotaPinned || sidebarQuotaHover) {
                    updateSidebarQuotaVisibility();
                }
            } catch {}
        }

        function refreshAllQuotaBadges() {
            for (const inst of instances.values()) {
                renderToolbarQuotaPill(inst);
            }
            enhanceOpenModelMenus();
            renderSidebarQuotaTrigger();
            if (sidebarQuotaPinned || sidebarQuotaHover) {
                renderSidebarQuotaPortal();
                positionSidebarQuotaPortal();
            }
        }

        function ensureInstanceUi(inst, comp) {
            inst.comp = comp;
            const { host, speedHost } = inst;

            let speedMoved = false;
            if (comp.speedParent && comp.speedParent.isConnected && comp.speedAfter && comp.speedAfter.parentElement === comp.speedParent) {
                if (speedHost.parentElement !== comp.speedParent || speedHost.previousElementSibling !== comp.speedAfter) {
                    comp.speedParent.insertBefore(speedHost, comp.speedAfter.nextSibling);
                    speedMoved = true;
                }
            } else if (speedHost.isConnected) {
                speedHost.remove();
                speedMoved = true;
            }

            let ringMoved = false;
            const parent = comp.mountParent;
            const targetBefore = comp.beforeNode && comp.beforeNode.parentElement === parent ? comp.beforeNode : null;
            const rawAfter = comp.afterNode && comp.afterNode.parentElement === parent ? comp.afterNode : null;
            const targetAfter = rawAfter && speedHost && speedHost.parentElement === parent && rawAfter === comp.speedAfter
                ? speedHost
                : rawAfter;
            if (targetAfter) {
                if (host.parentElement !== parent || host.previousElementSibling !== targetAfter) {
                    parent.insertBefore(host, targetAfter.nextSibling);
                    ringMoved = true;
                }
            } else if (targetBefore) {
                if (host.parentElement !== parent || host.nextElementSibling !== targetBefore) {
                    parent.insertBefore(host, targetBefore);
                    ringMoved = true;
                }
            } else if (host.parentElement !== parent) {
                parent.appendChild(host);
                ringMoved = true;
            }
            if (speedMoved || ringMoved || !inst.resizeObserver) {
                observeToolbar(inst, comp);
            }
            enhanceComposerModelBtn(inst);
            return Boolean(speedMoved || ringMoved);
        }

        function bindCardTrigger(inst, btn) {
            btn.addEventListener('pointerenter', () => {
                clearTimeout(closeTimer);
                if (pinnedOpen) return;
                hoverTimer = setTimeout(() => {
                    activeInst = inst;
                    hoverOpen = true;
                    renderPortalCard(inst);
                    updateCardVisibility();
                }, 200);
            });
            btn.addEventListener('pointerleave', () => {
                clearTimeout(hoverTimer);
                scheduleHoverClose();
            });
            btn.addEventListener('click', (e) => {
                e.stopPropagation();
                clearTimeout(hoverTimer);
                clearTimeout(closeTimer);
                if (pinnedOpen && activeInst === inst) {
                    pinnedOpen = false;
                    hoverOpen = false;
                } else {
                    activeInst = inst;
                    pinnedOpen = true;
                    renderPortalCard(inst);
                }
                updateCardVisibility();
            });
        }

        function closeCard() {
            pinnedOpen = false;
            hoverOpen = false;
            updateCardVisibility();
        }

        function scheduleHoverClose() {
            clearTimeout(closeTimer);
            closeTimer = setTimeout(() => {
                hoverOpen = false;
                updateCardVisibility();
            }, 160);
        }

        function getActiveAnchorTrigger() {
            if (!activeInst || !activeInst.root) return null;
            return activeInst.root.getElementById('ctx-trigger');
        }

        function updateCardVisibility() {
            ensureCardPortal();
            const card = cardRoot ? cardRoot.getElementById('ctx-card') : null;
            if (!card) return;
            const anchorEl = getActiveAnchorTrigger();
            const canShow = Boolean(
                activeInst &&
                activeInst.host.isConnected &&
                anchorEl &&
                activeInst.host.getAttribute('data-compact') !== 'hidden'
            );
            const open = Boolean((pinnedOpen || hoverOpen) && canShow);

            for (const inst of instances.values()) {
                const isThisInst = open && inst === activeInst;
                inst.root.getElementById('ctx-trigger').setAttribute('aria-expanded', String(isThisInst));
            }

            card.hidden = !open;
            if (open) {
                renderPortalCard(activeInst);
                positionCard();
            }
        }

        function positionCard() {
            if (!cardRoot) return;
            const card = cardRoot.getElementById('ctx-card');
            if (!card || card.hidden) return;
            const anchorEl = getActiveAnchorTrigger();
            if (!anchorEl || !anchorEl.isConnected) {
                card.hidden = true;
                return;
            }
            const tr = anchorEl.getBoundingClientRect();
            const cw = card.offsetWidth || 328;
            const ch = card.offsetHeight || 225;
            const idealLeft = tr.right - cw;
            const left = Math.min(Math.max(8, idealLeft), Math.max(8, window.innerWidth - cw - 8));
            let top = tr.top - ch - 8;
            if (top < 8) {
                top = Math.min(Math.max(8, window.innerHeight - ch - 8), tr.bottom + 8);
            }
            card.style.left = `${Math.round(left)}px`;
            card.style.top = `${Math.round(top)}px`;
        }

        function observeToolbar(inst, comp) {
            if (inst.resizeObserver) inst.resizeObserver.disconnect();
            if (typeof ResizeObserver !== 'function') return;
            inst.resizeObserver = new ResizeObserver(() => {
                fitInstanceLayout(inst, true);
                if (inst === activeInst) positionCard();
            });
            if (comp.toolbar) inst.resizeObserver.observe(comp.toolbar);
            if (comp.leftGroup) inst.resizeObserver.observe(comp.leftGroup);
            if (comp.speedParent && comp.speedParent !== comp.leftGroup) {
                inst.resizeObserver.observe(comp.speedParent);
            }
            if (comp.mountParent && comp.mountParent !== comp.leftGroup && comp.mountParent !== comp.speedParent) {
                inst.resizeObserver.observe(comp.mountParent);
            }
        }

        function fitInstanceLayout(inst, force = false) {
            const { host, speedHost, comp } = inst;
            if (!host || !comp || !comp.toolbar || !comp.toolbar.isConnected) return;
            const dark = detectDarkTheme(comp.box);
            const themeStr = dark ? 'dark' : 'light';
            if (host.getAttribute('data-theme') !== themeStr) {
                host.setAttribute('data-theme', themeStr);
            }
            if (speedHost && speedHost.isConnected && speedHost.getAttribute('data-theme') !== themeStr) {
                speedHost.setAttribute('data-theme', themeStr);
            }

            const tbWidth = comp.toolbar.clientWidth || 0;
            if (!force && inst.lastToolbarWidth === tbWidth && inst.lastDarkTheme === dark) {
                return;
            }
            inst.lastToolbarWidth = tbWidth;
            inst.lastDarkTheme = dark;

            const prevHostCompact = host.getAttribute('data-compact') || '';
            host.removeAttribute('data-compact');

            const lg = comp.leftGroup;
            const inLeft = Boolean(lg && comp.mountParent === lg);
            const isWrappedBelowModel = (el) => {
                if (!el || !el.isConnected || !comp.modelBtn || !comp.modelBtn.isConnected) return false;
                const mr = comp.modelBtn.getBoundingClientRect();
                const er = el.getBoundingClientRect();
                return er.width > 0 && mr.height > 0 && er.top >= mr.bottom - 2;
            };
            const leftOverflow = () => Boolean(lg && lg.isConnected && lg.scrollWidth > lg.clientWidth + 2);

            if (speedHost && speedHost.isConnected) {
                speedHost.removeAttribute('data-compact');
                if ((tbWidth > 0 && tbWidth < 250) || isWrappedBelowModel(speedHost)) {
                    speedHost.setAttribute('data-compact', 'hidden');
                }
            }

            let nextHostCompact = '';
            const wrapped = () => Boolean(inLeft && isWrappedBelowModel(host));
            const ringLeftOverflow = () => Boolean(inLeft && leftOverflow());
            const needCompact = (tbWidth > 0 && tbWidth < 340) || wrapped() || ringLeftOverflow();
            if (needCompact) {
                nextHostCompact = 'icon';
                host.setAttribute('data-compact', 'icon');
                if ((tbWidth > 0 && tbWidth < 200) || wrapped() || ringLeftOverflow()) {
                    nextHostCompact = 'hidden';
                    host.setAttribute('data-compact', 'hidden');
                }
            }

            if (inst === activeInst && (pinnedOpen || hoverOpen)) {
                if (prevHostCompact !== nextHostCompact) {
                    updateCardVisibility();
                } else {
                    positionCard();
                }
            }
        }

        function computeStatusState(payload) {
            const ctx = payload && payload.context;
            const hasRatio = Boolean(ctx && typeof ctx.usedFraction === 'number' && Number.isFinite(ctx.usedFraction));
            const ratio = hasRatio ? Math.max(0, ctx.usedFraction) : 0;
            const clampedRatio = Math.min(1, ratio);
            const pctInt = Math.round(clampedRatio * 100);

            let level = 'idle';
            let badgeText = '全新窗口';
            let pillSuffix = '';
            let adviceText = '新窗口记忆完全空白，最省额度，放心开始提问。';

            if (payload && payload.status === 'offline') {
                badgeText = '正在连接';
                adviceText = '正在连接本地服务，稍候即可显示当前窗口记忆状态。';
            } else if (payload && payload.status === 'error') {
                level = 'danger';
                badgeText = '读取失败';
                adviceText = '暂未读取到本窗口记忆数据，发送一条消息后会自动恢复。';
            } else if (ctx && !hasRatio) {
                level = 'normal';
                badgeText = '脑子清醒';
                adviceText = '当前聊天负担很轻，AI 记忆清晰、不费额外额度，放心继续聊。';
            } else if (hasRatio) {
                if (ratio >= 0.85) {
                    level = 'danger';
                    badgeText = '快塞满了 · 建议换窗';
                    pillSuffix = ' · 该换窗';
                    adviceText = '记忆快装满了！再聊下去 AI 容易忘事犯糊涂，且每句话都在翻倍扣额度！建议立刻新开窗口，或输入 /compact 压缩记忆。';
                } else if (ratio >= 0.65) {
                    level = 'warn';
                    badgeText = '聊得较长 · 偏费额度';
                    pillSuffix = ' · 偏满';
                    adviceText = '这个窗口积累的历史较多，每问一句都要重读上文，开始多费额度。手头这事办完建议新开个窗口。';
                } else {
                    level = 'normal';
                    badgeText = '脑子清醒';
                    adviceText = '当前聊天负担很轻，AI 记忆清晰、不费额外额度，放心继续聊。';
                }
            }
            return { ctx, hasRatio, ratio, clampedRatio, pctInt, level, badgeText, pillSuffix, adviceText };
        }

        function formatPct(fraction) {
            if (typeof fraction !== 'number' || !Number.isFinite(fraction) || fraction <= 0) return '0.0%';
            if (fraction < 0.0005) return '<0.1%';
            return `${(fraction * 100).toFixed(1)}%`;
        }

        function replaceChildrenSafe(parent, nodes) {
            if (!parent) return;
            while (parent.firstChild) parent.removeChild(parent.firstChild);
            for (const n of nodes) parent.appendChild(n);
        }

        function renderBreakdownSection(inst) {
            if (!cardRoot) return;
            const breakdownEl = cardRoot.getElementById('card-breakdown');
            const toggleBtn = cardRoot.getElementById('card-breakdown-toggle');
            const toggleText = cardRoot.getElementById('bd-toggle-text');
            const barEl = cardRoot.getElementById('bd-bar');
            const catListEl = cardRoot.getElementById('bd-categories');
            const noteEl = cardRoot.getElementById('bd-note');
            if (!breakdownEl || !toggleBtn) return;

            const bd = inst && inst.latestPayload ? inst.latestPayload.breakdown : null;
            toggleBtn.setAttribute('aria-expanded', String(breakdownOpen));
            if (toggleText) {
                toggleText.textContent = breakdownOpen ? '收起记忆构成明细' : '查看记忆都装了啥';
            }

            breakdownEl.hidden = !breakdownOpen;
            if (!breakdownOpen) return;

            const denom = bd && typeof bd.denomTokens === 'number' ? bd.denomTokens : 0;
            const segs = [];
            const catRows = [];
            const categories = bd && Array.isArray(bd.categories) ? bd.categories : [];
            for (const cat of categories) {
                const wordStr = formatApproxChineseWords(cat.tokens);
                const pctStr = cat.fraction === null || cat.fraction === undefined ? '—' : formatPct(cat.fraction);
                const title = `${cat.label}: ${formatExactTokens(cat.tokens)} Tokens${pctStr !== '—' ? ` · ${pctStr}` : ''}`;
                const frac = typeof cat.fraction === 'number'
                    ? cat.fraction
                    : (denom > 0 && typeof cat.tokens === 'number' ? cat.tokens / denom : 0);
                if (denom > 0 && typeof cat.tokens === 'number' && cat.tokens > 0 && frac > 0) {
                    const pct = Math.min(100, Math.max(0, frac * 100));
                    segs.push(
                        h('span', {
                            class: 'bd-seg',
                            title,
                            'data-free': cat.isFree ? 'true' : undefined,
                            style: `width:${pct.toFixed(2)}%;${cat.isFree ? '' : `background:${cat.color || '#64748b'};`}`,
                        })
                    );
                }
                catRows.push(
                    h(
                        'div',
                        { class: 'bd-row', title, 'data-free': cat.isFree ? 'true' : undefined },
                        h('span', { class: 'bd-dot', style: `background:${cat.color || '#64748b'}` }),
                        h('span', { class: 'bd-name' }, cat.label || cat.key),
                        h('span', { class: 'bd-tokens' }, wordStr),
                        h('span', { class: 'bd-pct' }, pctStr)
                    )
                );
            }
            if (barEl) {
                replaceChildrenSafe(barEl, segs);
                barEl.hidden = segs.length === 0;
            }
            replaceChildrenSafe(catListEl, catRows);

            if (noteEl) {
                if (!bd) {
                    noteEl.hidden = false;
                    noteEl.textContent = inst && inst.latestPayload && inst.latestPayload.status === 'error'
                        ? '暂无法读取记忆构成'
                        : '发送第一条消息后即可查看记忆构成';
                } else if (categories.length === 0) {
                    noteEl.hidden = false;
                    noteEl.textContent = '暂无构成明细';
                } else {
                    noteEl.hidden = true;
                    noteEl.textContent = '';
                }
            }
        }

        function renderPortalCard(inst) {
            ensureCardPortal();
            if (!cardPortal || !cardRoot || !inst) return;
            const dark = detectDarkTheme(inst.box);
            const payload = inst.latestPayload;
            const { ctx, hasRatio, clampedRatio, pctInt, level, badgeText, adviceText } = computeStatusState(payload);

            cardPortal.setAttribute('data-theme', dark ? 'dark' : 'light');
            cardPortal.setAttribute('data-level', level);

            cardRoot.getElementById('card-badge').textContent = badgeText;
            cardRoot.getElementById('card-advice').textContent = adviceText;

            const wordsEl = cardRoot.getElementById('card-words');
            const pctEl = cardRoot.getElementById('card-pct');
            const fillEl = cardRoot.getElementById('card-bar-fill');
            const meterWrap = cardRoot.getElementById('card-meter-wrap');
            const modelEl = cardRoot.getElementById('card-model');
            const tpsEl = cardRoot.getElementById('card-tps');
            const cacheEl = cardRoot.getElementById('card-cache');

            if (ctx && typeof ctx.usedTokens === 'number') {
                const usedWords = formatApproxChineseWords(ctx.usedTokens);
                const maxWords = ctx.maxTokens ? `（上限${formatApproxChineseWords(ctx.maxTokens)}）` : '';
                wordsEl.textContent = `已记住${usedWords}内容${maxWords}`;
                pctEl.textContent = hasRatio ? `${pctInt}% 已用` : '计算中';
                fillEl.style.width = `${(clampedRatio * 100).toFixed(1)}%`;
                meterWrap.title = `精确统计: 已用 ${formatExactTokens(ctx.usedTokens)}${ctx.maxTokens ? ` / 上限 ${formatExactTokens(ctx.maxTokens)}` : ''} Tokens`;
            } else {
                wordsEl.textContent = '新窗口暂无历史负担';
                pctEl.textContent = '0% 已用';
                fillEl.style.width = '0%';
                meterWrap.title = '发送消息后自动统计本窗口记忆占用';
            }

            const rawModel = (ctx && ctx.model)
                || (inst.selectedProfile ? `${inst.selectedProfile.baseName || inst.selectedRawText}` : inst.selectedRawText)
                || '';
            const friendlyModel = formatFriendlyModelName(rawModel);
            modelEl.textContent = friendlyModel;
            modelEl.title = rawModel || '';

            const isRunning = Boolean(payload && payload.running);
            const speedInfo = formatBeginnerSpeed(payload && payload.speed, isRunning);
            tpsEl.textContent = speedInfo.text;
            tpsEl.title = speedInfo.title;

            const cacheInfo = formatBeginnerCache(payload && payload.cache);
            cacheEl.textContent = cacheInfo.text;
            cacheEl.title = cacheInfo.title;
            cacheEl.setAttribute('data-tone', cacheInfo.tone);

            renderBreakdownSection(inst);
        }

        function renderInstance(inst) {
            const { host, root } = inst;
            const dark = detectDarkTheme(inst.box);
            const payload = inst.latestPayload;
            const { hasRatio, pctInt, level, pillSuffix, adviceText } = computeStatusState(payload);

            host.setAttribute('data-theme', dark ? 'dark' : 'light');
            host.setAttribute('data-level', level);

            const pctShort = hasRatio ? `${pctInt}%${pillSuffix}` : '0%';
            root.getElementById('mini-pct').textContent = pctShort;
            root.getElementById('ctx-trigger').setAttribute('aria-label', `当前窗口记忆量 ${pctShort}：${adviceText}`);

            renderToolbarQuotaPill(inst);
            fitInstanceLayout(inst);
            if (inst === activeInst && (pinnedOpen || hoverOpen)) {
                renderPortalCard(inst);
                positionCard();
            }
        }

        async function refreshInstance(inst, force = false) {
            if (inst.isFetching) return;
            const convId = inst.conversationId;
            const myEpoch = inst.fetchEpoch;
            if (!convId) {
                inst.lastFetchAt = Date.now();
                const alreadyNew = inst.latestPayload && inst.latestPayload.status === 'new' && inst.latestPayload.conversationId === null;
                if (!alreadyNew) {
                    inst.latestPayload = { status: 'new', running: false, conversationId: null, context: null, cache: null, speed: null, breakdown: null };
                    renderInstance(inst);
                }
                return;
            }
            inst.isFetching = true;
            inst.lastFetchAt = Date.now();
            try {
                const res = await window.__agCtxBridge.getMetrics(convId, force);
                if (myEpoch !== inst.fetchEpoch || convId !== inst.conversationId) return;
                const nextPayload = res || { status: 'error', running: false, conversationId: convId, context: null, cache: null, speed: null, breakdown: null };
                if (nextPayload.status === 'ready' || nextPayload.status === 'waiting') {
                    cachePayload(convId, nextPayload);
                } else if (nextPayload.status === 'error' || nextPayload.status === 'new') {
                    payloadCache.delete(convId);
                }
                inst.latestPayload = nextPayload;
                renderInstance(inst);
            } catch {
                // 保持已有显示，待下一轮自动重连
            } finally {
                if (myEpoch === inst.fetchEpoch) {
                    inst.isFetching = false;
                }
            }
        }

        function sync() {
            ensureGlobalModelStyles();
            enhanceOpenModelMenus();

            const comps = findAllComposers();
            const seen = new Set(comps.map((c) => c.box));

            for (const [box, inst] of instances.entries()) {
                if (seen.has(box)) continue;
                if (inst.resizeObserver) inst.resizeObserver.disconnect();
                if (inst.modelBtnObserver) inst.modelBtnObserver.disconnect();
                if (inst.host.isConnected) inst.host.remove();
                if (inst.speedHost.isConnected) inst.speedHost.remove();
                instances.delete(box);
                if (activeInst === inst) {
                    activeInst = null;
                    closeCard();
                }
            }

            syncSidebarQuotaMount();
            if (!comps.length) return;
            ensureCardPortal();

            for (const comp of comps) {
                let inst = instances.get(comp.box);
                const isNew = !inst;
                if (isNew) {
                    inst = createInstance(comp);
                    instances.set(comp.box, inst);
                }
                const moved = ensureInstanceUi(inst, comp);
                const nextId = resolveConversationId(comp);
                if (isNew || nextId !== inst.conversationId) {
                    inst.conversationId = nextId;
                    inst.fetchEpoch++;
                    inst.latestPayload = nextId ? (payloadCache.get(nextId) || null) : null;
                    inst.lastFetchAt = 0;
                    inst.lastToolbarWidth = -1;
                    inst.isFetching = false;
                    renderInstance(inst);
                    void refreshInstance(inst, true);
                    void refreshQuotas(false);
                } else if (moved || (comp.toolbar && comp.toolbar.clientWidth !== inst.lastToolbarWidth)) {
                    fitInstanceLayout(inst, true);
                }
            }
        }

        function scheduleSync() {
            if (layoutScheduled) return;
            layoutScheduled = true;
            requestAnimationFrame(() => {
                layoutScheduled = false;
                sync();
            });
        }

        function scheduleThrottledSync() {
            if (layoutScheduled || attrSyncTimer !== null) return;
            attrSyncTimer = setTimeout(() => {
                attrSyncTimer = null;
                scheduleSync();
            }, 120);
        }

        function isOwnUiTarget(target) {
            if (!target) return false;
            if (cardPortal && (target === cardPortal || cardPortal.contains(target))) return true;
            if (sidebarQuotaHost && (target === sidebarQuotaHost || sidebarQuotaHost.contains(target))) return true;
            if (sidebarQuotaPortal && (target === sidebarQuotaPortal || sidebarQuotaPortal.contains(target))) return true;
            if (target.nodeType === 1 && target.closest && target.closest('[data-ag-localization-skip="true"]')) return true;
            if (target.parentElement && target.parentElement.closest && target.parentElement.closest('[data-ag-localization-skip="true"]')) return true;
            for (const inst of instances.values()) {
                if (target === inst.host || inst.host.contains(target)) return true;
                if (target === inst.speedHost || inst.speedHost.contains(target)) return true;
            }
            return false;
        }

        const SKIP_STYLE_ATTR_TAGS = new Set(['SPAN', 'SVG', 'PATH', 'CIRCLE', 'CODE', 'PRE', 'I', 'B', 'A', 'P']);
        const domObserver = new MutationObserver((records) => {
            let needImmediate = false;
            let needThrottled = false;
            for (let i = 0; i < records.length; i++) {
                const r = records[i];
                const t = r.target;
                if (isOwnUiTarget(t)) continue;
                if (r.type === 'childList') {
                    needImmediate = true;
                    break;
                }
                if (r.type === 'attributes') {
                    const attr = r.attributeName;
                    if (attr === 'data-cascade-id' || attr === 'data-testid' || attr === 'hidden' || attr === 'inert') {
                        needImmediate = true;
                        break;
                    }
                    if (t && t.nodeType === 1) {
                        const tag = t.tagName ? t.tagName.toUpperCase() : '';
                        if (SKIP_STYLE_ATTR_TAGS.has(tag) || t.hasAttribute('data-index') || t.hasAttribute('data-line-number') || t.hasAttribute('data-line-tokens')) {
                            continue;
                        }
                        needThrottled = true;
                    }
                }
            }
            if (needImmediate) scheduleSync();
            else if (needThrottled) scheduleThrottledSync();
        });
        domObserver.observe(document.documentElement, {
            childList: true,
            subtree: true,
            attributes: true,
            attributeFilter: ['class', 'style', 'hidden', 'inert', 'data-cascade-id', 'data-testid'],
        });

        document.addEventListener('pointerdown', () => {
            if (pinnedOpen || hoverOpen) closeCard();
            if (sidebarQuotaPinned || sidebarQuotaHover) closeSidebarQuota();
        });
        document.addEventListener('keydown', (e) => {
            if (e.key === 'Escape' && (pinnedOpen || hoverOpen)) closeCard();
            if (e.key === 'Escape' && (sidebarQuotaPinned || sidebarQuotaHover)) closeSidebarQuota();
        });
        document.addEventListener('focusin', scheduleSync);
        window.addEventListener('resize', () => {
            for (const inst of instances.values()) {
                fitInstanceLayout(inst, true);
            }
            positionCard();
            positionSidebarQuotaPortal();
        });

        setInterval(() => {
            sync();
            const now = Date.now();
            for (const inst of instances.values()) {
                const isErr = Boolean(inst.latestPayload && inst.latestPayload.status === 'error');
                const interval = (document.hidden || isErr) ? 10000 : (inst.latestPayload && inst.latestPayload.running ? 1100 : 2200);
                if (now - inst.lastFetchAt >= interval) {
                    void refreshInstance(inst, false);
                }
            }
            if (!document.hidden && now - quotaState.lastFetchAt >= 25000) {
                void refreshQuotas(false);
            }
        }, 1000);

        void refreshQuotas(true);

        if (document.readyState === 'loading') {
            document.addEventListener('DOMContentLoaded', sync, { once: true });
        } else {
            sync();
        }
    }

    const RENDERER_INJECT_SOURCE = `'use strict';(${rendererBootstrap.toString()})();`;

    function isTargetHubWebContents(wc) {
        if (!wc || wc.isDestroyed()) return false;
        const wcType = typeof wc.getType === 'function' ? wc.getType() : '';
        if (wcType === 'webview' || wcType === 'devtools' || wcType === 'remote' || wcType === 'offscreen' || wcType === 'backgroundPage') {
            return false;
        }
        if (hubUtils && typeof hubUtils.getLocalHubWindows === 'function' && typeof hubUtils.getHubWebContents === 'function') {
            try {
                const hubWins = hubUtils.getLocalHubWindows();
                if (Array.isArray(hubWins) && hubWins.length > 0) {
                    return hubWins.some((w) => hubUtils.getHubWebContents(w) === wc);
                }
            } catch {}
        }
        return true;
    }

    function injectIntoWebContents(wc) {
        if (!isTargetHubWebContents(wc)) return;
        const url = typeof wc.getURL === 'function' ? wc.getURL() : '';
        if (!LOCAL_ORIGIN_RE.test(url)) return;
        Promise.resolve(wc.executeJavaScript(RENDERER_INJECT_SOURCE, false)).catch((err) => {
            if (err && err.message) {
                console.warn('[ag-ctx-monitor] renderer inject failed:', err.message);
            }
        });
    }

    app.on('web-contents-created', (_event, wc) => {
        wc.on('dom-ready', () => injectIntoWebContents(wc));
        wc.on('did-finish-load', () => injectIntoWebContents(wc));
    });

    try {
        const list = typeof webContents?.getAllWebContents === 'function'
            ? webContents.getAllWebContents()
            : BrowserWindow.getAllWindows().map((w) => !w.isDestroyed() && w.webContents).filter(Boolean);
        for (const wc of list) {
            injectIntoWebContents(wc);
        }
    } catch {}
})();
