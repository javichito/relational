import ValidationError from './errors/ValidationError.js';

export const MAX_REGEX_PATTERN_LENGTH = 1024;
export const MAX_NFA_STATES = 4096;
export const MAX_QUANTIFIER_REPEAT = 1000;
export const MAX_REGEX_GROUP_DEPTH = 64;

const MAX_REGEX_CACHE = 256;
const REGEX_CACHE = new Map();

const OP_SPLIT = 0;
const OP_EPSILON = 1;
const OP_CHAR = 2;
const OP_ASSERT_BOL = 3;
const OP_ASSERT_EOL = 4;
const OP_ASSERT_WORD = 5;
const OP_ASSERT_NON_WORD = 6;
const OP_MATCH = 7;

const POSIX_CLASSES = {
    alpha: (c) => (c >= 65 && c <= 90) || (c >= 97 && c <= 122),
    digit: (c) => c >= 48 && c <= 57,
    alnum: (c) => (c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122),
    space: (c) => c === 32 || (c >= 9 && c <= 13),
    lower: (c) => c >= 97 && c <= 122,
    upper: (c) => c >= 65 && c <= 90,
    xdigit: (c) => (c >= 48 && c <= 57) || (c >= 65 && c <= 70) || (c >= 97 && c <= 102),
    punct: (c) => (c >= 33 && c <= 47) || (c >= 58 && c <= 64) || (c >= 91 && c <= 96) || (c >= 123 && c <= 126),
    blank: (c) => c === 32 || c === 9,
    print: (c) => c >= 32 && c <= 126,
    graph: (c) => c >= 33 && c <= 126,
    cntrl: (c) => (c >= 0 && c <= 31) || c === 127
};

function regexSyntaxError(message) {
    return new ValidationError(message, '2201B');
}

function isWordCode(code) {
    return (
        (code >= 48 && code <= 57) ||
        (code >= 65 && code <= 90) ||
        code === 95 ||
        (code >= 97 && code <= 122)
    );
}

function isSpaceCode(code) {
    return (
        code === 32 ||
        (code >= 9 && code <= 13) ||
        code === 0x00a0 ||
        code === 0x1680 ||
        (code >= 0x2000 && code <= 0x200a) ||
        code === 0x2028 ||
        code === 0x2029 ||
        code === 0x202f ||
        code === 0x205f ||
        code === 0x3000 ||
        code === 0xfeff
    );
}

function isLineTerminator(code) {
    return code === 10 || code === 13 || code === 0x2028 || code === 0x2029;
}

function makeDotMatcher() {
    return (code) => !isLineTerminator(code);
}

function makeLiteralMatcher(ch, caseInsensitive) {
    const targetCode = ch.charCodeAt(0);
    if (!caseInsensitive) {
        return (code) => code === targetCode;
    }
    const lower = ch.toLowerCase();
    const upper = ch.toUpperCase();
    const loCode = lower.length === 1 ? lower.charCodeAt(0) : targetCode;
    const hiCode = upper.length === 1 ? upper.charCodeAt(0) : targetCode;
    if (loCode === targetCode && hiCode === targetCode) {
        return (code) => code === targetCode;
    }
    return (code) => code === loCode || code === hiCode;
}

function makeShorthandMatcher(spec) {
    switch (spec) {
        case 'd':
            return (code) => code >= 48 && code <= 57;
        case 'D':
            return (code) => !(code >= 48 && code <= 57);
        case 'w':
            return (code) => isWordCode(code);
        case 'W':
            return (code) => !isWordCode(code);
        case 's':
            return (code) => isSpaceCode(code);
        case 'S':
            return (code) => !isSpaceCode(code);
        default:
            return null;
    }
}

function makeCharClassMatcher(asciiBitmap, extraPredicates, negated) {
    return (code, ch) => {
        let matched = false;
        if (code < 128) {
            matched = asciiBitmap[code] === 1;
            // Pre-negated in the bitmap for O(1) ASCII checks.
            return matched;
        }
        for (let i = 0; i < extraPredicates.length; i++) {
            if (extraPredicates[i](code, ch)) {
                matched = true;
                break;
            }
        }
        return negated ? !matched : matched;
    };
}

class RegexParser {
    constructor(pattern, caseInsensitive) {
        this.pattern = pattern;
        this.ci = caseInsensitive;
        this.pos = 0;
        this.depth = 0;
    }

    parse() {
        const ast = this._parseAlternation();
        if (this.pos !== this.pattern.length) {
            throw regexSyntaxError(`Invalid regular expression: unexpected '${this.pattern[this.pos]}' at position ${this.pos}`);
        }
        return ast;
    }

    _parseAlternation() {
        const branches = [this._parseConcat()];
        while (this.pos < this.pattern.length && this.pattern[this.pos] === '|') {
            this.pos += 1;
            branches.push(this._parseConcat());
        }
        return branches.length === 1 ? branches[0] : { type: 'ALT', branches };
    }

    _parseConcat() {
        const parts = [];
        while (this.pos < this.pattern.length) {
            const ch = this.pattern[this.pos];
            if (ch === '|' || ch === ')') {
                break;
            }
            parts.push(this._parseQuantified());
        }
        if (parts.length === 0) {
            return { type: 'EMPTY' };
        }
        return parts.length === 1 ? parts[0] : { type: 'CONCAT', parts };
    }

    _parseQuantified() {
        const atom = this._parseAtom();
        const quant = this._tryParseQuantifier();
        if (!quant) {
            return atom;
        }
        if (this._tryPeekInvalidChainedQuantifier()) {
            throw regexSyntaxError('Invalid regular expression: multiple consecutive quantifiers');
        }
        return {
            type: 'REPEAT',
            child: atom,
            min: quant.min,
            max: quant.max
        };
    }

    _tryPeekInvalidChainedQuantifier() {
        if (this.pos >= this.pattern.length) return false;
        const next = this.pattern[this.pos];
        if (next === '*' || next === '+' || next === '?') {
            return true;
        }
        return next === '{';
    }

    _tryParseQuantifier() {
        if (this.pos >= this.pattern.length) return null;
        const ch = this.pattern[this.pos];
        let min = 0;
        let max = null;

        if (ch === '*') {
            this.pos += 1;
            min = 0;
            max = null;
        } else if (ch === '+') {
            this.pos += 1;
            min = 1;
            max = null;
        } else if (ch === '?') {
            this.pos += 1;
            min = 0;
            max = 1;
        } else if (ch === '{') {
            const parsed = this._parseBraceQuantifier();
            min = parsed.min;
            max = parsed.max;
        } else {
            return null;
        }

        // Lazy '?' does not change match existence semantics in Thompson NFA, so accept it cleanly.
        if (this.pos < this.pattern.length && this.pattern[this.pos] === '?') {
            this.pos += 1;
        }

        return { min, max };
    }

    _parseBraceQuantifier() {
        const startPos = this.pos;
        this.pos += 1; // '{'
        const closeIdx = this.pattern.indexOf('}', this.pos);
        if (closeIdx === -1) {
            throw regexSyntaxError(`Invalid regular expression: unclosed '{' at position ${startPos}`);
        }
        const body = this.pattern.slice(this.pos, closeIdx);
        const match = /^(\d+)(?:,(\d*))?$/.exec(body);
        if (!match) {
            throw regexSyntaxError(`Invalid regular expression: invalid repetition quantifier '{${body}}'`);
        }

        const min = Number.parseInt(match[1], 10);
        if (!Number.isSafeInteger(min) || min > MAX_QUANTIFIER_REPEAT) {
            throw regexSyntaxError(`Invalid regular expression: repetition count exceeds ${MAX_QUANTIFIER_REPEAT}`);
        }

        let max;
        if (match[2] === undefined) {
            max = min;
        } else if (match[2] === '') {
            max = null;
        } else {
            max = Number.parseInt(match[2], 10);
            if (!Number.isSafeInteger(max) || max > MAX_QUANTIFIER_REPEAT) {
                throw regexSyntaxError(`Invalid regular expression: repetition count exceeds ${MAX_QUANTIFIER_REPEAT}`);
            }
            if (max < min) {
                throw regexSyntaxError(`Invalid regular expression: repetition bounds out of order '{${body}}'`);
            }
        }

        this.pos = closeIdx + 1;
        return { min, max };
    }

    _parseAtom() {
        const ch = this.pattern[this.pos];
        if (ch === '*' || ch === '+' || ch === '?' || ch === '{') {
            throw regexSyntaxError(`Invalid regular expression: nothing to repeat at position ${this.pos}`);
        }
        if (ch === '(') {
            return this._parseGroup();
        }
        if (ch === '[') {
            return this._parseCharClass();
        }
        if (ch === '^') {
            this.pos += 1;
            return { type: 'ASSERT', op: OP_ASSERT_BOL };
        }
        if (ch === '$') {
            this.pos += 1;
            return { type: 'ASSERT', op: OP_ASSERT_EOL };
        }
        if (ch === '.') {
            this.pos += 1;
            return { type: 'CHAR', matchFn: makeDotMatcher() };
        }
        if (ch === '\\') {
            return this._parseEscapeOutsideClass();
        }
        this.pos += 1;
        return { type: 'CHAR', matchFn: makeLiteralMatcher(ch, this.ci) };
    }

    _parseGroup() {
        const openPos = this.pos;
        this.pos += 1; // '('
        this.depth += 1;
        if (this.depth > MAX_REGEX_GROUP_DEPTH) {
            throw regexSyntaxError(`Invalid regular expression: group nesting depth exceeds ${MAX_REGEX_GROUP_DEPTH}`);
        }

        try {
            if (this.pos < this.pattern.length && this.pattern[this.pos] === '?') {
                if (this.pattern[this.pos + 1] === ':') {
                    this.pos += 2;
                } else {
                    throw regexSyntaxError(`Unsupported regular expression group construct at position ${openPos}`);
                }
            }

            const inner = this._parseAlternation();
            if (this.pos >= this.pattern.length || this.pattern[this.pos] !== ')') {
                throw regexSyntaxError(`Invalid regular expression: unclosed '(' at position ${openPos}`);
            }
            this.pos += 1;
            return inner;
        } finally {
            this.depth -= 1;
        }
    }

    _parseEscapeOutsideClass() {
        this.pos += 1; // '\'
        if (this.pos >= this.pattern.length) {
            throw regexSyntaxError('Invalid regular expression: trailing backslash');
        }
        const esc = this.pattern[this.pos];
        if (esc >= '1' && esc <= '9') {
            throw regexSyntaxError('Regular expression backreferences are not supported');
        }
        if (esc === 'b') {
            this.pos += 1;
            return { type: 'ASSERT', op: OP_ASSERT_WORD };
        }
        if (esc === 'B') {
            this.pos += 1;
            return { type: 'ASSERT', op: OP_ASSERT_NON_WORD };
        }
        const shorthand = makeShorthandMatcher(esc);
        if (shorthand) {
            this.pos += 1;
            return { type: 'CHAR', matchFn: shorthand };
        }
        const literalChar = this._readEscapedChar();
        return { type: 'CHAR', matchFn: makeLiteralMatcher(literalChar, this.ci) };
    }

    _readEscapedChar() {
        const esc = this.pattern[this.pos];
        this.pos += 1;
        switch (esc) {
            case 'n': return '\n';
            case 'r': return '\r';
            case 't': return '\t';
            case 'f': return '\f';
            case 'v': return '\v';
            case '0': return '\0';
            case 'x': {
                const hex = this.pattern.slice(this.pos, this.pos + 2);
                if (!/^[0-9a-fA-F]{2}$/.test(hex)) {
                    throw regexSyntaxError(`Invalid regular expression escape \\x${hex}`);
                }
                this.pos += 2;
                return String.fromCharCode(Number.parseInt(hex, 16));
            }
            case 'u': {
                if (this.pattern[this.pos] === '{') {
                    const closeIdx = this.pattern.indexOf('}', this.pos + 1);
                    if (closeIdx === -1) {
                        throw regexSyntaxError('Invalid regular expression unicode escape');
                    }
                    const hex = this.pattern.slice(this.pos + 1, closeIdx);
                    if (!/^[0-9a-fA-F]+$/.test(hex)) {
                        throw regexSyntaxError(`Invalid regular expression escape \\u{${hex}}`);
                    }
                    const cp = Number.parseInt(hex, 16);
                    if (cp > 0x10ffff) {
                        throw regexSyntaxError(`Invalid regular expression code point \\u{${hex}}`);
                    }
                    this.pos = closeIdx + 1;
                    return cp <= 0xffff ? String.fromCharCode(cp) : String.fromCharCode(cp & 0xffff);
                }
                const hex = this.pattern.slice(this.pos, this.pos + 4);
                if (!/^[0-9a-fA-F]{4}$/.test(hex)) {
                    throw regexSyntaxError(`Invalid regular expression escape \\u${hex}`);
                }
                this.pos += 4;
                return String.fromCharCode(Number.parseInt(hex, 16));
            }
            default:
                return esc;
        }
    }

    _addClassCodePoint(asciiBitmap, extraPredicates, ch) {
        const variants = this.ci ? [ch, ch.toLowerCase(), ch.toUpperCase()] : [ch];
        for (const variant of variants) {
            if (variant.length !== 1) continue;
            const code = variant.charCodeAt(0);
            if (code < 128) {
                asciiBitmap[code] = 1;
            } else {
                extraPredicates.push((c) => c === code);
            }
        }
    }

    _addClassRange(asciiBitmap, extraPredicates, startCode, endCode) {
        if (startCode > endCode) {
            throw regexSyntaxError('Invalid regular expression: character class range out of order');
        }
        const asciiEnd = Math.min(endCode, 127);
        for (let code = startCode; code <= asciiEnd; code++) {
            asciiBitmap[code] = 1;
            if (this.ci) {
                if (code >= 65 && code <= 90) {
                    asciiBitmap[code + 32] = 1;
                } else if (code >= 97 && code <= 122) {
                    asciiBitmap[code - 32] = 1;
                }
            }
        }
        if (endCode >= 128) {
            const hiStart = Math.max(startCode, 128);
            if (!this.ci) {
                extraPredicates.push((c) => c >= hiStart && c <= endCode);
            } else {
                extraPredicates.push((c, ch) => {
                    if (c >= hiStart && c <= endCode) return true;
                    const lo = ch.toLowerCase().charCodeAt(0);
                    const up = ch.toUpperCase().charCodeAt(0);
                    return (lo >= hiStart && lo <= endCode) || (up >= hiStart && up <= endCode);
                });
            }
        }
    }

    _parseCharClass() {
        const openPos = this.pos;
        this.pos += 1; // '['
        let negated = false;
        if (this.pos < this.pattern.length && this.pattern[this.pos] === '^') {
            negated = true;
            this.pos += 1;
        }

        const asciiBitmap = new Uint8Array(128);
        const extraPredicates = [];
        let hasItem = false;

        // First ']' right after '[' or '[^' is a literal only when another ']' closes the class.
        while (this.pos < this.pattern.length) {
            const ch = this.pattern[this.pos];
            if (ch === ']' && hasItem) {
                this.pos += 1;
                if (negated) {
                    for (let i = 0; i < 128; i++) {
                        asciiBitmap[i] ^= 1;
                    }
                }
                return { type: 'CHAR', matchFn: makeCharClassMatcher(asciiBitmap, extraPredicates, negated) };
            }

            if (ch === '[' && this.pattern[this.pos + 1] === ':') {
                this._parsePosixClass(asciiBitmap, extraPredicates);
                hasItem = true;
                continue;
            }

            const atom = this._readClassAtom();
            hasItem = true;

            if (atom.shorthand) {
                const fn = atom.shorthand;
                for (let code = 0; code < 128; code++) {
                    if (fn(code)) {
                        asciiBitmap[code] = 1;
                    }
                }
                extraPredicates.push((code) => fn(code));
                continue;
            }

            if (
                this.pos < this.pattern.length &&
                this.pattern[this.pos] === '-' &&
                this.pos + 1 < this.pattern.length &&
                this.pattern[this.pos + 1] !== ']'
            ) {
                this.pos += 1; // '-'
                const endAtom = this._readClassAtom();
                if (endAtom.shorthand) {
                    throw regexSyntaxError('Invalid regular expression character class range');
                }
                this._addClassRange(asciiBitmap, extraPredicates, atom.ch.charCodeAt(0), endAtom.ch.charCodeAt(0));
            } else {
                this._addClassCodePoint(asciiBitmap, extraPredicates, atom.ch);
            }
        }

        throw regexSyntaxError(`Invalid regular expression: unclosed '[' at position ${openPos}`);
    }

    _parsePosixClass(asciiBitmap, extraPredicates) {
        const closeIdx = this.pattern.indexOf(':]', this.pos + 2);
        if (closeIdx === -1) {
            throw regexSyntaxError(`Invalid regular expression POSIX character class at position ${this.pos}`);
        }
        const name = this.pattern.slice(this.pos + 2, closeIdx);
        const fn = POSIX_CLASSES[name];
        if (!fn) {
            throw regexSyntaxError(`Unknown POSIX character class '[:${name}:]'`);
        }
        for (let code = 0; code < 128; code++) {
            if (fn(code)) {
                asciiBitmap[code] = 1;
            } else if (this.ci && (name === 'lower' || name === 'upper')) {
                if ((code >= 65 && code <= 90) || (code >= 97 && code <= 122)) {
                    asciiBitmap[code] = 1;
                }
            }
        }
        if (this.ci && (name === 'lower' || name === 'upper')) {
            extraPredicates.push((code) => POSIX_CLASSES.alpha(code));
        }
        this.pos = closeIdx + 2;
    }

    _readClassAtom() {
        const ch = this.pattern[this.pos];
        if (ch !== '\\') {
            this.pos += 1;
            return { ch, shorthand: null };
        }
        this.pos += 1; // '\'
        if (this.pos >= this.pattern.length) {
            throw regexSyntaxError('Invalid regular expression: trailing backslash in character class');
        }
        const esc = this.pattern[this.pos];
        if (esc >= '1' && esc <= '9') {
            throw regexSyntaxError('Regular expression backreferences are not supported');
        }
        if (esc === 'b') {
            this.pos += 1;
            return { ch: '\b', shorthand: null };
        }
        const shorthand = makeShorthandMatcher(esc);
        if (shorthand) {
            this.pos += 1;
            return { ch: null, shorthand };
        }
        return { ch: this._readEscapedChar(), shorthand: null };
    }
}

class NfaCompiler {
    constructor() {
        this.states = [];
    }

    emit(state) {
        if (this.states.length >= MAX_NFA_STATES) {
            throw regexSyntaxError(`Regular expression exceeds maximum compiled complexity (${MAX_NFA_STATES} states)`);
        }
        const id = this.states.length;
        this.states.push(state);
        return id;
    }

    patch(outs, target) {
        for (let i = 0; i < outs.length; i++) {
            const { stateId, field } = outs[i];
            this.states[stateId][field] = target;
        }
    }

    compile(ast) {
        const frag = this._compileNode(ast);
        const matchId = this.emit({ op: OP_MATCH });
        this.patch(frag.outs, matchId);
        return {
            states: this.states,
            startState: frag.start,
            matchState: matchId
        };
    }

    _compileNode(node) {
        switch (node.type) {
            case 'EMPTY': {
                const s = this.emit({ op: OP_EPSILON, out1: -1 });
                return { start: s, outs: [{ stateId: s, field: 'out1' }] };
            }
            case 'CHAR': {
                const s = this.emit({ op: OP_CHAR, matchFn: node.matchFn, out1: -1 });
                return { start: s, outs: [{ stateId: s, field: 'out1' }] };
            }
            case 'ASSERT': {
                const s = this.emit({ op: node.op, out1: -1 });
                return { start: s, outs: [{ stateId: s, field: 'out1' }] };
            }
            case 'CONCAT': {
                let firstStart = -1;
                let prevOuts = null;
                for (let i = 0; i < node.parts.length; i++) {
                    const frag = this._compileNode(node.parts[i]);
                    if (firstStart === -1) {
                        firstStart = frag.start;
                    } else {
                        this.patch(prevOuts, frag.start);
                    }
                    prevOuts = frag.outs;
                }
                return { start: firstStart, outs: prevOuts };
            }
            case 'ALT': {
                let current = this._compileNode(node.branches[0]);
                for (let i = 1; i < node.branches.length; i++) {
                    const right = this._compileNode(node.branches[i]);
                    const split = this.emit({ op: OP_SPLIT, out1: current.start, out2: right.start });
                    current = {
                        start: split,
                        outs: [...current.outs, ...right.outs]
                    };
                }
                return current;
            }
            case 'REPEAT':
                return this._compileRepeat(node.child, node.min, node.max);
            default:
                throw regexSyntaxError(`Unsupported regex AST node: ${node.type}`);
        }
    }

    _compileRepeat(child, min, max) {
        const parts = [];
        for (let i = 0; i < min; i++) {
            parts.push(this._compileNode(child));
        }

        if (max === null) {
            const body = this._compileNode(child);
            const split = this.emit({ op: OP_SPLIT, out1: body.start, out2: -1 });
            this.patch(body.outs, split);
            parts.push({ start: split, outs: [{ stateId: split, field: 'out2' }] });
        } else {
            const optionalCount = max - min;
            for (let i = 0; i < optionalCount; i++) {
                const body = this._compileNode(child);
                const split = this.emit({ op: OP_SPLIT, out1: body.start, out2: -1 });
                parts.push({
                    start: split,
                    outs: [...body.outs, { stateId: split, field: 'out2' }]
                });
            }
        }

        if (parts.length === 0) {
            const s = this.emit({ op: OP_EPSILON, out1: -1 });
            return { start: s, outs: [{ stateId: s, field: 'out1' }] };
        }

        const start = parts[0].start;
        let outs = parts[0].outs;
        for (let i = 1; i < parts.length; i++) {
            this.patch(outs, parts[i].start);
            outs = parts[i].outs;
        }
        return { start, outs };
    }
}

function hasGuaranteedBolAnchor(ast) {
    if (!ast) return false;
    if (ast.type === 'ASSERT' && ast.op === OP_ASSERT_BOL) return true;
    if (ast.type === 'CONCAT' && ast.parts.length > 0) {
        return hasGuaranteedBolAnchor(ast.parts[0]);
    }
    if (ast.type === 'ALT') {
        return ast.branches.every((b) => hasGuaranteedBolAnchor(b));
    }
    return false;
}

class SafeRegex {
    constructor(pattern, caseInsensitive, compiled, startAnchored) {
        this.pattern = pattern;
        this.caseInsensitive = caseInsensitive;
        this.states = compiled.states;
        this.startState = compiled.startState;
        this.matchState = compiled.matchState;
        this.startAnchored = startAnchored;
        this._visited = new Int32Array(this.states.length);
        this._gen = 0;
        this._stack = [];
    }

    _addClosure(targetList, seedStates, input, pos) {
        this._gen += 1;
        if (this._gen === 0x7fffffff) {
            this._visited.fill(0);
            this._gen = 1;
        }
        const gen = this._gen;
        const visited = this._visited;
        const states = this.states;
        const stack = this._stack;
        stack.length = 0;

        for (let i = seedStates.length - 1; i >= 0; i--) {
            stack.push(seedStates[i]);
        }

        while (stack.length > 0) {
            const id = stack.pop();
            if (id < 0 || visited[id] === gen) continue;
            visited[id] = gen;

            const st = states[id];
            switch (st.op) {
                case OP_SPLIT:
                    if (st.out2 >= 0) stack.push(st.out2);
                    if (st.out1 >= 0) stack.push(st.out1);
                    break;
                case OP_EPSILON:
                    if (st.out1 >= 0) stack.push(st.out1);
                    break;
                case OP_ASSERT_BOL:
                    if (pos === 0 && st.out1 >= 0) stack.push(st.out1);
                    break;
                case OP_ASSERT_EOL:
                    if (pos === input.length && st.out1 >= 0) stack.push(st.out1);
                    break;
                case OP_ASSERT_WORD: {
                    const leftWord = pos > 0 && isWordCode(input.charCodeAt(pos - 1));
                    const rightWord = pos < input.length && isWordCode(input.charCodeAt(pos));
                    if (leftWord !== rightWord && st.out1 >= 0) stack.push(st.out1);
                    break;
                }
                case OP_ASSERT_NON_WORD: {
                    const leftWord = pos > 0 && isWordCode(input.charCodeAt(pos - 1));
                    const rightWord = pos < input.length && isWordCode(input.charCodeAt(pos));
                    if (leftWord === rightWord && st.out1 >= 0) stack.push(st.out1);
                    break;
                }
                case OP_MATCH:
                    return true;
                case OP_CHAR:
                    targetList.push(id);
                    break;
                default:
                    break;
            }
        }
        return false;
    }

    /**
     * Tests whether any substring of `input` matches the compiled regular expression in O(|P| * |input|) time.
     * @param {string} input - Target text to test
     * @returns {boolean}
     */
    test(input) {
        const text = typeof input === 'string' ? input : String(input);
        const states = this.states;
        const current = [];
        const nextSeeds = [];

        if (this._addClosure(current, [this.startState], text, 0)) {
            return true;
        }

        for (let pos = 0; pos < text.length; pos++) {
            if (current.length === 0 && this.startAnchored) {
                return false;
            }
            const ch = text[pos];
            const code = text.charCodeAt(pos);
            nextSeeds.length = 0;

            for (let i = 0; i < current.length; i++) {
                const st = states[current[i]];
                if (st.matchFn(code, ch)) {
                    nextSeeds.push(st.out1);
                }
            }

            if (!this.startAnchored) {
                nextSeeds.push(this.startState);
            }

            current.length = 0;
            if (nextSeeds.length > 0 && this._addClosure(current, nextSeeds, text, pos + 1)) {
                return true;
            }
        }

        return false;
    }
}

/**
 * Compiles and caches a user-supplied regex pattern using a linear-time Thompson NFA
 * engine that guarantees O(|pattern| * |input|) matching without catastrophic backtracking.
 * @param {string} pattern - Raw regular expression pattern
 * @param {boolean} [caseInsensitive=false] - Whether matching should be case-insensitive
 * @returns {SafeRegex} Compiled safe regex matcher
 * @throws {ValidationError} If syntax is invalid, unsupported, or exceeds resource limits (SQLSTATE 2201B)
 */
export function compileSafeRegex(pattern, caseInsensitive = false) {
    if (typeof pattern !== 'string') {
        throw regexSyntaxError('Regular expression pattern must be a string');
    }
    if (pattern.length > MAX_REGEX_PATTERN_LENGTH) {
        throw regexSyntaxError(`Regular expression pattern exceeds maximum length (${MAX_REGEX_PATTERN_LENGTH})`);
    }

    const cacheKey = `${caseInsensitive ? 'i' : 's'}:${pattern}`;
    const cached = REGEX_CACHE.get(cacheKey);
    if (cached) {
        return cached;
    }

    const ast = new RegexParser(pattern, caseInsensitive).parse();
    const compiled = new NfaCompiler().compile(ast);
    const regex = new SafeRegex(pattern, caseInsensitive, compiled, hasGuaranteedBolAnchor(ast));

    if (REGEX_CACHE.size >= MAX_REGEX_CACHE) {
        const oldestKey = REGEX_CACHE.keys().next().value;
        REGEX_CACHE.delete(oldestKey);
    }
    REGEX_CACHE.set(cacheKey, regex);
    return regex;
}
