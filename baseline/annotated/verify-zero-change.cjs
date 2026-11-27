// ============================================================================
// 文件: verify-zero-change.cjs
// 用途: 注释工程"非注释代码字符零改动"中央校验脚本（node 运行）。
// 用法: node verify-zero-change.cjs <当前源码根 Windows 路径> <注释前快照根 Windows 路径>
// 方法: 对快照内每个文件，剥离两侧注释（C++ 处理字符串/字符/raw string；
//       CMake 处理 # 与引号），去掉空白行、去行尾空白后逐行比对。
//       只允许注释差异；任何代码行差异即失败（exit 1）。
// 注意: 新增文件不在快照内，不参与比对；缩进（行首空白）保留参与比对。
// ============================================================================
'use strict';
const fs = require('fs');
const path = require('path');

const curRoot = process.argv[2];
const snapRoot = process.argv[3];
if (!curRoot || !snapRoot) {
    console.error('usage: node verify-zero-change.cjs <curRoot> <snapRoot>');
    process.exit(2);
}

// 剥离 C/C++ 注释：状态机处理 普通/行注释/块注释/字符串/字符/raw string。
function stripCpp(src) {
    let out = '';
    let i = 0;
    const n = src.length;
    while (i < n) {
        const c = src[i];
        const c2 = i + 1 < n ? src[i + 1] : '';
        // raw string: R"delim( ... )delim"（含 u8R/LR/uR/UR 前缀，前缀字符已原样输出）
        if (c === 'R' && c2 === '"') {
            let j = i + 2;
            let delim = '';
            while (j < n && src[j] !== '(') { delim += src[j]; j++; }
            const close = ')' + delim + '"';
            const end = src.indexOf(close, j + 1);
            const stop = end === -1 ? n : end + close.length;
            out += src.slice(i, stop);
            i = stop;
            continue;
        }
        if (c === '/' && c2 === '/') {
            while (i < n && src[i] !== '\n') i++;
            continue;
        }
        if (c === '/' && c2 === '*') {
            i += 2;
            while (i < n && !(src[i] === '*' && src[i + 1] === '/')) i++;
            i = Math.min(i + 2, n);
            out += ' '; // 块注释折算为一个空格，避免粘连相邻 token
            continue;
        }
        if (c === '"' || c === "'") {
            const q = c;
            out += c; i++;
            while (i < n) {
                if (src[i] === '\\') { out += src.slice(i, i + 2); i += 2; continue; }
                out += src[i];
                if (src[i] === q) { i++; break; }
                i++;
            }
            continue;
        }
        out += c; i++;
    }
    return out;
}

// 剥离 CMake 注释：# 行注释（引号外）与 #[[ ]] 块注释；引号内原样保留。
function stripCMake(src) {
    let out = '';
    let i = 0;
    const n = src.length;
    while (i < n) {
        const c = src[i];
        if (c === '#' && src[i + 1] === '[' && src[i + 2] === '[') {
            const end = src.indexOf(']]', i + 3);
            i = end === -1 ? n : end + 2;
            out += ' ';
            continue;
        }
        if (c === '#') {
            while (i < n && src[i] !== '\n') i++;
            continue;
        }
        if (c === '"') {
            out += c; i++;
            while (i < n) {
                if (src[i] === '\\') { out += src.slice(i, i + 2); i += 2; continue; }
                out += src[i];
                if (src[i] === '"') { i++; break; }
                i++;
            }
            continue;
        }
        out += c; i++;
    }
    return out;
}

// 规范化：剥注释 → 按行拆 → 去行尾空白 → 丢空白行。行首缩进保留。
function normalize(text, isCMake) {
    const stripped = isCMake ? stripCMake(text) : stripCpp(text);
    return stripped.split(/\r?\n/)
        .map(l => l.replace(/[ \t]+$/, ''))
        .filter(l => l.trim().length > 0);
}

function walk(dir, base, acc) {
    for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
        const full = path.join(dir, ent.name);
        if (ent.isDirectory()) walk(full, base, acc);
        else acc.push(path.relative(base, full));
    }
    return acc;
}

const files = walk(snapRoot, snapRoot, []).sort();
let fail = 0, ok = 0, missing = 0;
for (const rel of files) {
    const curFile = path.join(curRoot, rel);
    if (!fs.existsSync(curFile)) {
        console.log('MISSING  ' + rel);
        missing++; fail++;
        continue;
    }
    const isCMake = /CMakeLists\.txt$|\.cmake$/.test(rel);
    const a = normalize(fs.readFileSync(path.join(snapRoot, rel), 'utf8').replace(/^\uFEFF/, ''), isCMake);
    const b = normalize(fs.readFileSync(curFile, 'utf8').replace(/^\uFEFF/, ''), isCMake);
    let diffAt = -1;
    const m = Math.max(a.length, b.length);
    for (let k = 0; k < m; k++) {
        if (a[k] !== b[k]) { diffAt = k; break; }
    }
    if (diffAt === -1) { ok++; continue; }
    fail++;
    console.log('DIFF     ' + rel + '  (规范化后第 ' + (diffAt + 1) + ' 行)');
    console.log('  快照: ' + JSON.stringify(a[diffAt]));
    console.log('  当前: ' + JSON.stringify(b[diffAt]));
}
console.log('----------------------------------------');
console.log('比对文件数=' + files.length + '  零差异=' + ok + '  失败=' + fail + '（含缺失 ' + missing + '）');
process.exit(fail === 0 ? 0 : 1);