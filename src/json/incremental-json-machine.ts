// 面向内嵌工具事件载荷的栈式增量 JSON 状态机
// 逐字符追踪容器深度、字符串转义与 \uXXXX 跨块边界，实时反馈字符串字面量屏蔽信号
//
// 在紧缩的 maxPendingBytes 预算下，本状态机支持对工具事件的顶层「非核心扩展字段」做流式裁剪：
// 一旦某非核心字段的原始字节超过 maxFieldResidentBytes，就丢弃已驻留文本、继续以影子模式
// 完成结构/转义/\uXXXX 校验，并仅保留确定性的长度与内容摘要。核心必填字段永不被裁剪，
// 仍逐字精确提取，从而保证公开答疑与私下个案转介的字段隔离校验照常执行。

import { DecodedCharSpan, JsonValue, StreamDiagnostic, TrimmedFieldDigest } from '../types/stream-types';

type ExpectState = 'expect_value' | 'expect_value_or_array_end' | 'expect_key_or_end' | 'expect_key' | 'expect_colon' | 'expect_comma_or_end' | 'expect_eof' | 'faulted';
type LexMode = 'structural' | 'string_body' | 'string_escape' | 'string_unicode' | 'number' | 'literal';
type StringTarget = 'value' | 'object_key';
type FieldValueKind = 'string' | 'container' | 'scalar';

interface ObjectFrame { readonly kind: 'object'; readonly entries: Record<string, JsonValue>; pendingKey: string | null; readonly openByteOffset: number }
interface ArrayFrame { readonly kind: 'array'; readonly items: JsonValue[]; readonly openByteOffset: number }
type ContainerFrame = ObjectFrame | ArrayFrame;

interface ActiveField {
  readonly fieldName: string;
  readonly isCoreField: boolean;
  readonly valueKind: FieldValueKind;
  readonly startByte: number;
  rawBytes: number;
  rawCharCount: number;
  hashA: number;
  hashB: number;
  trimmed: boolean;
}

export interface JsonFinishResult {
  readonly ok: boolean;
  readonly value?: JsonValue;
  readonly diagnostic?: StreamDiagnostic;
  readonly trimmedFields: readonly TrimmedFieldDigest[];
}

export interface JsonMachineResetOptions {
  readonly coreFieldNames?: readonly string[];
  // 单个顶层非核心字段允许驻留的最大原始字节数；未提供时不做剪切
  readonly maxFieldResidentBytes?: number;
}

const STRICT_JSON_NUMBER_RE = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;
const ESCAPE_MAP: Readonly<Record<string, string>> = { '"': '"', '\\': '\\', '/': '/', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' };

const HASH_A_BASIS = 0x811c9dc5;
const HASH_B_BASIS = 0x9e3779b9;
const HASH_PRIME = 0x01000193;

// v1 / v2 全部核心业务字段别名（含公开/私下隔离校验所需的私密标记键）。
// 核心字段永不参与流式裁剪，必须逐字提取用于契约校验与字段隔离判定。
const CORE_FIELD_ALIASES: Readonly<Record<string, readonly string[]>> = {
  policy_card: [
    'cardId', 'card_code', 'topic', 'generalRule', 'summary',
    'applicableGroups', 'applicable_groups', 'effectivePeriod', 'effective_from',
    'residentPhone', 'resident_phone', 'privateCaseToken', 'private_case_token',
  ],
  handoff_ticket: [
    'ticketId', 'ticket_no', 'targetDepartment', 'target_dept', 'issueSummary', 'question_digest',
    'slaHours', 'reply_within_hours', 'contactChannel', 'channel',
    'requiresMaterialCheck', 'need_materials',
  ],
  followup_plan: [
    'planId', 'plan_id', 'ticketId', 'ref_ticket', 'checklist', 'steps',
    'deadlineHours', 'window_hours', 'ownerDept', 'owner_dept',
  ],
};

const ALL_KNOWN_CORE_FIELDS: readonly string[] = Array.from(
  new Set(Object.values(CORE_FIELD_ALIASES).flat()),
);

export function deriveCoreFieldNames(toolName: string): readonly string[] {
  return CORE_FIELD_ALIASES[toolName] ?? ALL_KNOWN_CORE_FIELDS;
}

function hashUnit(state: number, codeUnit: number): number {
  return Math.imul((state ^ codeUnit) >>> 0, HASH_PRIME) >>> 0;
}

function hashText(state: number, text: string): number {
  let h = state >>> 0;
  for (let i = 0; i < text.length; i += 1) h = hashUnit(h, text.charCodeAt(i));
  return h >>> 0;
}

function formatFieldDigest(field: ActiveField): string {
  return `${field.hashA.toString(16).padStart(8, '0')}${field.hashB.toString(16).padStart(8, '0')}`;
}

// 供下游独立复核被裁剪原始材料的一致性摘要：同一算法、同一初值
export function computeFieldContentDigest(chars: Iterable<string>): string {
  let a = HASH_A_BASIS;
  let b = HASH_B_BASIS;
  for (const ch of chars) {
    for (let i = 0; i < ch.length; i += 1) {
      const unit = ch.charCodeAt(i);
      a = hashUnit(a, unit);
      b = hashUnit(b, unit);
    }
  }
  return `${a.toString(16).padStart(8, '0')}${b.toString(16).padStart(8, '0')}`;
}

export class IncrementalJsonMachine {
  private maxDepth: number;
  private expectState: ExpectState = 'expect_value';
  private lexMode: LexMode = 'structural';
  private stringTarget: StringTarget = 'value';
  private containerStack: ContainerFrame[] = [];
  private tokenBuffer = '';
  private expectedLiteral = '';
  private unicodeHexBuffer = '';
  private tokenStartByte = 0;
  private lastSeenByteEnd = 0;
  private hasCompletedRoot = false;
  private completedValue: JsonValue = null;
  private faultDiagnostic: StreamDiagnostic | null = null;
  private coreFieldNames: ReadonlySet<string> = new Set<string>();
  private maxFieldResidentBytes = Number.POSITIVE_INFINITY;
  private activeField: ActiveField | null = null;
  private trimmedFields: TrimmedFieldDigest[] = [];
  private completedTrimmedBytes = 0;

  public constructor(maxDepth = 24) { this.maxDepth = maxDepth; }

  public reset(maxDepth?: number, options?: JsonMachineResetOptions): void {
    if (typeof maxDepth === 'number') this.maxDepth = maxDepth;
    this.expectState = 'expect_value';
    this.lexMode = 'structural';
    this.stringTarget = 'value';
    this.containerStack = [];
    this.tokenBuffer = '';
    this.expectedLiteral = '';
    this.unicodeHexBuffer = '';
    this.tokenStartByte = 0;
    this.lastSeenByteEnd = 0;
    this.hasCompletedRoot = false;
    this.completedValue = null;
    this.faultDiagnostic = null;
    this.coreFieldNames = new Set(options?.coreFieldNames ?? []);
    const cap = options?.maxFieldResidentBytes;
    this.maxFieldResidentBytes = typeof cap === 'number' && Number.isFinite(cap) && cap >= 0
      ? cap
      : Number.POSITIVE_INFINITY;
    this.activeField = null;
    this.trimmedFields = [];
    this.completedTrimmedBytes = 0;
  }

  public isInsideStringLiteral(): boolean {
    return this.expectState !== 'faulted' && (this.lexMode === 'string_body' || this.lexMode === 'string_escape' || this.lexMode === 'string_unicode');
  }

  public hasFault(): boolean { return this.expectState === 'faulted'; }
  public getFaultDiagnostic(): StreamDiagnostic | null { return this.faultDiagnostic; }
  public get currentDepth(): number { return this.containerStack.length; }

  // 已被流式摘要消化、不再计入实时待定内存的原始字节数
  public get trimmedDiscardedBytes(): number {
    return this.completedTrimmedBytes + (this.activeField?.trimmed ? this.activeField.rawBytes : 0);
  }

  public getTrimmedFields(): readonly TrimmedFieldDigest[] { return this.trimmedFields; }

  public feedChar(span: DecodedCharSpan): StreamDiagnostic | null {
    this.lastSeenByteEnd = span.byteEnd;
    if (this.hasFault()) return this.faultDiagnostic;
    if (this.activeField) this.accountFieldChar(span);
    if (this.lexMode === 'string_body') { this.consumeStringBody(span); return this.faultDiagnostic; }
    if (this.lexMode === 'string_escape') { this.consumeStringEscape(span); return this.faultDiagnostic; }
    if (this.lexMode === 'string_unicode') { this.consumeStringUnicode(span); return this.faultDiagnostic; }
    if (this.lexMode === 'literal') { this.consumeLiteralChar(span); return this.faultDiagnostic; }
    if (this.lexMode === 'number') {
      if (this.isNumberContinuationChar(span.text)) { this.tokenBuffer += span.text; return null; }
      this.finalizeNumberToken(span.byteStart);
      if (this.hasFault()) return this.faultDiagnostic;
    }
    this.consumeStructuralChar(span);
    return this.faultDiagnostic;
  }

  public finishPayload(closingBoundaryByteOffset: number): JsonFinishResult {
    if (this.hasFault() && this.faultDiagnostic) return { ok: false, diagnostic: this.faultDiagnostic, trimmedFields: [...this.trimmedFields] };
    if (this.lexMode === 'number') {
      this.finalizeNumberToken(closingBoundaryByteOffset);
      if (this.hasFault() && this.faultDiagnostic) return { ok: false, diagnostic: this.faultDiagnostic, trimmedFields: [...this.trimmedFields] };
    } else if (this.lexMode !== 'structural') {
      this.recordFault('JSON_SYNTAX_ERROR', this.tokenStartByte, closingBoundaryByteOffset, `工具事件 JSON 载荷结束时仍有未闭合词法单元（${this.lexMode}）`);
      return { ok: false, diagnostic: this.faultDiagnostic!, trimmedFields: [...this.trimmedFields] };
    }
    if (this.containerStack.length > 0) {
      const top = this.containerStack[this.containerStack.length - 1]!;
      this.recordFault('JSON_SYNTAX_ERROR', top.openByteOffset, closingBoundaryByteOffset, `工具事件 JSON 容器未闭合（深度=${this.containerStack.length}）`);
      return { ok: false, diagnostic: this.faultDiagnostic!, trimmedFields: [...this.trimmedFields] };
    }
    if (!this.hasCompletedRoot || this.expectState !== 'expect_eof') {
      this.recordFault('JSON_SYNTAX_ERROR', this.lastSeenByteEnd, closingBoundaryByteOffset, '工具事件 JSON 载荷为空或缺少完整根值');
      return { ok: false, diagnostic: this.faultDiagnostic!, trimmedFields: [...this.trimmedFields] };
    }
    return { ok: true, value: this.completedValue, trimmedFields: [...this.trimmedFields] };
  }

  public exportSnapshot(): Record<string, unknown> {
    return {
      maxDepth: this.maxDepth, expectState: this.expectState, lexMode: this.lexMode, stringTarget: this.stringTarget,
      containerStack: structuredClone(this.containerStack), tokenBuffer: this.tokenBuffer,
      expectedLiteral: this.expectedLiteral, unicodeHexBuffer: this.unicodeHexBuffer,
      tokenStartByte: this.tokenStartByte, lastSeenByteEnd: this.lastSeenByteEnd,
      hasCompletedRoot: this.hasCompletedRoot, completedValue: structuredClone(this.completedValue),
      faultDiagnostic: this.faultDiagnostic ? { ...this.faultDiagnostic } : null,
      coreFieldNames: [...this.coreFieldNames],
      maxFieldResidentBytes: Number.isFinite(this.maxFieldResidentBytes) ? this.maxFieldResidentBytes : null,
      activeField: this.activeField ? { ...this.activeField } : null,
      trimmedFields: this.trimmedFields.map((f) => ({ ...f })),
      completedTrimmedBytes: this.completedTrimmedBytes,
    };
  }

  public restoreSnapshot(raw: Record<string, unknown>): void {
    this.maxDepth = Number(raw.maxDepth ?? 24);
    this.expectState = raw.expectState as ExpectState;
    this.lexMode = raw.lexMode as LexMode;
    this.stringTarget = raw.stringTarget as StringTarget;
    this.containerStack = structuredClone(raw.containerStack as ContainerFrame[]);
    this.tokenBuffer = String(raw.tokenBuffer ?? '');
    this.expectedLiteral = String(raw.expectedLiteral ?? '');
    this.unicodeHexBuffer = String(raw.unicodeHexBuffer ?? '');
    this.tokenStartByte = Number(raw.tokenStartByte ?? 0);
    this.lastSeenByteEnd = Number(raw.lastSeenByteEnd ?? 0);
    this.hasCompletedRoot = Boolean(raw.hasCompletedRoot);
    this.completedValue = structuredClone(raw.completedValue as JsonValue);
    this.faultDiagnostic = raw.faultDiagnostic ? structuredClone(raw.faultDiagnostic as StreamDiagnostic) : null;
    this.coreFieldNames = new Set((raw.coreFieldNames as string[]) ?? []);
    this.maxFieldResidentBytes = typeof raw.maxFieldResidentBytes === 'number'
      ? Number(raw.maxFieldResidentBytes)
      : Number.POSITIVE_INFINITY;
    this.activeField = raw.activeField ? structuredClone(raw.activeField as ActiveField) : null;
    this.trimmedFields = ((raw.trimmedFields as TrimmedFieldDigest[]) ?? []).map((f) => ({ ...f }));
    this.completedTrimmedBytes = Number(raw.completedTrimmedBytes ?? 0);
  }

  private accountFieldChar(span: DecodedCharSpan): void {
    const field = this.activeField;
    if (!field) return;
    // 顶层标量数值的终止符（逗号/右括号）属于父对象而非该字段；
    // 容器内部的数值终止符仍属于该字段的物理跨度
    if (this.lexMode === 'number' && field.valueKind === 'scalar' && !this.isNumberContinuationChar(span.text)) return;
    field.rawBytes += span.byteEnd - span.byteStart;
    field.rawCharCount += 1;
    field.hashA = hashText(field.hashA, span.text);
    field.hashB = hashText(field.hashB, span.text);
    if (
      !field.trimmed &&
      !field.isCoreField &&
      field.valueKind !== 'scalar' &&
      field.rawBytes > this.maxFieldResidentBytes
    ) {
      this.beginFieldTrim(field);
    }
  }

  private beginFieldTrim(field: ActiveField): void {
    field.trimmed = true;
    if (field.valueKind === 'string') {
      // 丢弃字符串已驻留的原文，后续仅做转义与 \uXXXX 校验
      this.tokenBuffer = '';
      return;
    }
    // 容器值：清空该字段内部已驻留的子树，仅保留结构校验
    for (let i = 1; i < this.containerStack.length; i += 1) {
      const frame = this.containerStack[i]!;
      if (frame.kind === 'object') {
        for (const key of Object.keys(frame.entries)) delete frame.entries[key];
        frame.pendingKey = null;
      } else {
        frame.items.length = 0;
      }
    }
  }

  private consumeStructuralChar(span: DecodedCharSpan): void {
    const ch = span.text;
    if (ch === ' ' || ch === '\t' || ch === '\r' || ch === '\n') return;

    if (this.expectState === 'expect_value_or_array_end') {
      if (ch === ']') {
        const popped = this.containerStack.pop();
        if (!popped || popped.kind !== 'array') { this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, 'JSON 数组闭合括号不匹配'); return; }
        this.attachCompletedValue(popped.items, span.byteStart, span.byteEnd);
        return;
      }
      this.expectState = 'expect_value';
      this.startValueToken(span);
      return;
    }
    if (this.expectState === 'expect_value') { this.startValueToken(span); return; }
    if (this.expectState === 'expect_key_or_end') {
      if (ch === '}') {
        const popped = this.containerStack.pop();
        if (!popped || popped.kind !== 'object') { this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, 'JSON 对象闭合花括号不匹配'); return; }
        this.attachCompletedValue(popped.entries, span.byteStart, span.byteEnd);
        return;
      }
      if (ch === '"') { this.beginString('object_key', span.byteStart); return; }
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 对象期望属性名或 "}"，遇到 "${ch}"`);
      return;
    }
    if (this.expectState === 'expect_key') {
      if (ch === '"') { this.beginString('object_key', span.byteStart); return; }
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 逗号后期望属性名字符串，遇到 "${ch}"`);
      return;
    }
    if (this.expectState === 'expect_colon') {
      if (ch === ':') { this.expectState = 'expect_value'; return; }
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 属性名后期望 ":"，遇到 "${ch}"`);
      return;
    }
    if (this.expectState === 'expect_comma_or_end') {
      const top = this.containerStack[this.containerStack.length - 1];
      if (!top) { this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, 'JSON 容器栈为空'); return; }
      if (top.kind === 'object') {
        if (ch === ',') this.expectState = 'expect_key';
        else if (ch === '}') { this.containerStack.pop(); this.attachCompletedValue(top.entries, span.byteStart, span.byteEnd); }
        else this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 对象成员后期望 "," 或 "}"，遇到 "${ch}"`);
        return;
      }
      if (ch === ',') this.expectState = 'expect_value';
      else if (ch === ']') { this.containerStack.pop(); this.attachCompletedValue(top.items, span.byteStart, span.byteEnd); }
      else this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 数组元素后期望 "," 或 "]"，遇到 "${ch}"`);
      return;
    }
    if (this.expectState === 'expect_eof') {
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 根值结束后出现多余字符 "${ch}"`);
    }
  }

  private startValueToken(span: DecodedCharSpan): void {
    const ch = span.text;
    this.maybeTrackTopLevelField(span);
    if (ch === '{' || ch === '[') {
      if (this.containerStack.length + 1 > this.maxDepth) {
        this.recordFault('JSON_DEPTH_EXCEEDED', span.byteStart, span.byteEnd, `JSON 嵌套深度超过上限 ${this.maxDepth}`);
        return;
      }
      if (ch === '{') {
        this.containerStack.push({ kind: 'object', entries: {}, pendingKey: null, openByteOffset: span.byteStart });
        this.expectState = 'expect_key_or_end';
      } else {
        this.containerStack.push({ kind: 'array', items: [], openByteOffset: span.byteStart });
        this.expectState = 'expect_value_or_array_end';
      }
      return;
    }
    if (ch === '"') { this.beginString('value', span.byteStart); return; }
    if (ch === '-' || (ch >= '0' && ch <= '9')) { this.lexMode = 'number'; this.tokenBuffer = ch; this.tokenStartByte = span.byteStart; return; }
    if (ch === 't' || ch === 'f' || ch === 'n') {
      this.lexMode = 'literal';
      this.tokenBuffer = ch;
      this.expectedLiteral = ch === 't' ? 'true' : ch === 'f' ? 'false' : 'null';
      this.tokenStartByte = span.byteStart;
      return;
    }
    this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 值起始遇到非法字符 "${ch}"`);
  }

  private maybeTrackTopLevelField(span: DecodedCharSpan): void {
    if (this.containerStack.length !== 1) return;
    const top = this.containerStack[0]!;
    if (top.kind !== 'object' || top.pendingKey === null) return;
    const valueKind: FieldValueKind = span.text === '"' ? 'string' : (span.text === '{' || span.text === '[') ? 'container' : 'scalar';
    const field: ActiveField = {
      fieldName: top.pendingKey,
      isCoreField: this.coreFieldNames.has(top.pendingKey),
      valueKind,
      startByte: span.byteStart,
      rawBytes: 0,
      rawCharCount: 0,
      hashA: HASH_A_BASIS,
      hashB: HASH_B_BASIS,
      trimmed: false,
    };
    this.activeField = field;
    // 值起始字符本身属于该字段的原始跨度
    this.accountFieldChar(span);
  }

  private beginString(target: StringTarget, startByte: number): void {
    this.lexMode = 'string_body';
    this.stringTarget = target;
    this.tokenBuffer = '';
    this.tokenStartByte = startByte;
  }

  private consumeStringBody(span: DecodedCharSpan): void {
    if (span.codePoint < 0x20) {
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 字符串含未转义控制字符 0x${span.codePoint.toString(16)}`);
      return;
    }
    if (span.text === '\\') { this.lexMode = 'string_escape'; return; }
    if (span.text === '"') {
      const value = this.activeField?.trimmed ? '' : this.tokenBuffer;
      this.tokenBuffer = '';
      this.lexMode = 'structural';
      if (this.stringTarget === 'object_key') {
        const top = this.containerStack[this.containerStack.length - 1];
        if (!top || top.kind !== 'object') { this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, 'JSON 属性名缺少所属对象帧'); return; }
        top.pendingKey = value;
        this.expectState = 'expect_colon';
      } else {
        this.attachCompletedValue(value, this.tokenStartByte, span.byteEnd);
      }
      return;
    }
    if (!this.activeField?.trimmed) this.tokenBuffer += span.text;
  }

  private consumeStringEscape(span: DecodedCharSpan): void {
    const mapped = ESCAPE_MAP[span.text];
    if (mapped !== undefined) {
      if (!this.activeField?.trimmed) this.tokenBuffer += mapped;
      this.lexMode = 'string_body';
      return;
    }
    if (span.text === 'u') { this.unicodeHexBuffer = ''; this.lexMode = 'string_unicode'; return; }
    this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 字符串含非法转义 "\\${span.text}"`);
  }

  private consumeStringUnicode(span: DecodedCharSpan): void {
    if (!/^[0-9a-fA-F]$/.test(span.text)) {
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON \\uXXXX 含非十六进制字符 "${span.text}"`);
      return;
    }
    this.unicodeHexBuffer += span.text;
    if (this.unicodeHexBuffer.length === 4) {
      if (!this.activeField?.trimmed) this.tokenBuffer += String.fromCharCode(Number.parseInt(this.unicodeHexBuffer, 16));
      this.unicodeHexBuffer = '';
      this.lexMode = 'string_body';
    }
  }

  private consumeLiteralChar(span: DecodedCharSpan): void {
    if (span.text !== this.expectedLiteral[this.tokenBuffer.length]) {
      this.recordFault('JSON_SYNTAX_ERROR', this.tokenStartByte, span.byteEnd, `JSON 字面量错误，期望 "${this.expectedLiteral}"`);
      return;
    }
    this.tokenBuffer += span.text;
    if (this.tokenBuffer.length === this.expectedLiteral.length) {
      const raw = this.tokenBuffer;
      this.tokenBuffer = '';
      this.expectedLiteral = '';
      this.lexMode = 'structural';
      this.attachCompletedValue(raw === 'true' ? true : raw === 'false' ? false : null, this.tokenStartByte, span.byteEnd);
    }
  }

  private finalizeNumberToken(endByteOffset: number): void {
    const raw = this.tokenBuffer;
    this.tokenBuffer = '';
    this.lexMode = 'structural';
    const parsed = Number(raw);
    if (!STRICT_JSON_NUMBER_RE.test(raw) || !Number.isFinite(parsed)) {
      this.recordFault('JSON_SYNTAX_ERROR', this.tokenStartByte, endByteOffset, `JSON 数值格式非法："${raw}"`);
      return;
    }
    this.attachCompletedValue(parsed, this.tokenStartByte, endByteOffset);
  }

  private attachCompletedValue(value: JsonValue, startByte: number, endByte: number): void {
    const field = this.activeField;
    // 顶层字段值在此完成：记录裁剪摘要并丢弃占位值
    if (field && this.containerStack.length === 1) {
      const top = this.containerStack[0]!;
      if (top.kind !== 'object') { this.recordFault('JSON_SYNTAX_ERROR', startByte, endByte, 'JSON 顶层字段缺少所属对象帧'); return; }
      if (top.pendingKey === null) { this.recordFault('JSON_SYNTAX_ERROR', startByte, endByte, 'JSON 对象缺少待赋值属性键'); return; }
      let storedValue = value;
      if (field.trimmed) {
        this.completedTrimmedBytes += field.rawBytes;
        this.trimmedFields.push({
          fieldName: field.fieldName,
          originalByteLength: field.rawBytes,
          originalCharCount: field.rawCharCount,
          contentDigest: formatFieldDigest(field),
          startByteOffset: field.startByte,
          endByteOffset: endByte,
        });
        storedValue = null;
      }
      top.entries[top.pendingKey] = storedValue;
      top.pendingKey = null;
      this.activeField = null;
      this.expectState = 'expect_comma_or_end';
      return;
    }
    if (this.containerStack.length === 0) {
      this.completedValue = value;
      this.hasCompletedRoot = true;
      this.expectState = 'expect_eof';
      return;
    }
    const top = this.containerStack[this.containerStack.length - 1]!;
    // 影子模式下不再驻留被裁剪子树内部的任何值
    if (field?.trimmed) {
      if (top.kind === 'object') top.pendingKey = null;
      this.expectState = 'expect_comma_or_end';
      return;
    }
    if (top.kind === 'array') { top.items.push(value); this.expectState = 'expect_comma_or_end'; return; }
    if (top.pendingKey === null) { this.recordFault('JSON_SYNTAX_ERROR', startByte, endByte, 'JSON 对象缺少待赋值属性键'); return; }
    top.entries[top.pendingKey] = value;
    top.pendingKey = null;
    this.expectState = 'expect_comma_or_end';
  }

  private isNumberContinuationChar(ch: string): boolean {
    return (ch >= '0' && ch <= '9') || ch === '.' || ch === 'e' || ch === 'E' || ch === '+' || ch === '-';
  }

  private recordFault(code: 'JSON_SYNTAX_ERROR' | 'JSON_DEPTH_EXCEEDED', startByteOffset: number, endByteOffset: number, message: string): void {
    this.expectState = 'faulted';
    this.lexMode = 'structural';
    this.faultDiagnostic = { code, severity: 'error', layer: 'json', startByteOffset, endByteOffset: Math.max(startByteOffset, endByteOffset), message };
  }
}
