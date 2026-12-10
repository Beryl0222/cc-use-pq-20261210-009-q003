// 紧缩 maxPendingBytes 预算下的 <tool_event> 非核心扩展字段流式裁剪、
// 摘要核对、坏流熔断与断点续解一致性集成测试

import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { computeFieldContentDigest } from '../src/json/incremental-json-machine';
import { StageCueStreamProcessor } from '../src/pipeline/stream-processor';
import type { CompleteStreamRun } from '../src/pipeline/stream-processor';
import { TrimmedFieldDigest } from '../src/types/stream-types';
import {
  buildChunkSchedule,
  runWithCheckpoints,
  SplitEquivalenceVerifier,
} from '../src/verifier/split-verifier';

const BASE_CONFIG = {
  maxPendingBytes: 1024,
  maxJsonDepth: 24,
  strictEntityCheck: true,
  maxFieldResidentBytes: 256,
  maxToolEventScanBytes: 64 * 1024,
};

// 数千字节的咨询对话实录：含转义引号、反斜杠、\uXXXX 编码、多字节汉字与示例性 </tool_event> 文本
const CONSULT_ESCAPE_SOURCE =
  '咨询对话实录：观众询问异地接续等待期与补缴月数折算，坐席逐条记录。' +
  '示例标签 " </tool_event> " 仅作文本；转义引号 \\" 与双反斜杠 \\\\；' +
  'Unicode 转义 \\u4fbf\\u6c11\\u54a8\\u8be2；多字节符号【核】与补充说明。';

function bigConsultTranscript(repeat = 40): string {
  return CONSULT_ESCAPE_SOURCE.repeat(repeat);
}

function handoffStreamWithExtensions(): { stream: string; payloadRaw: string } {
  const payload =
    '{' +
    `"consultTranscript":${JSON.stringify(bigConsultTranscript())},` +
    `"extraNotes":[${JSON.stringify(bigConsultTranscript(6))},${JSON.stringify('补充说明'.repeat(30))}],` +
    `"nested":{"deep_note":${JSON.stringify('嵌套扩展材料'.repeat(20))},"flags":[true,null,-1.5]},` +
    '"ticketId":"TKT-2026-777","targetDepartment":"medical_benefit_desk",' +
    `"issueSummary":${JSON.stringify('跨统筹区参保中断后等待期核定（内嵌 </tool_event> 字符串）')},` +
    '"slaHours":24,"contactChannel":"private_inbox","requiresMaterialCheck":true' +
    '}';
  const stream =
    '<cue id="c-handoff" role="specialist" dept="medicare_desk" mode="private_referral" turn="1" ts="19:00:00">' +
    '<tool_event name="handoff_ticket" schema="v2" id="evt-777">' +
    payload +
    '</tool_event></cue>' +
    '<stamp cue="c-handoff" ticket="TKT-2026-777" schema="v2" reviewer="duty_auditor" verdict="approved" ts="19:05:00"/>';
  return { stream, payloadRaw: payload };
}

function followupStreamWithExtensions(): string {
  const payload =
    '{' +
    `"backgroundDigest":${JSON.stringify(bigConsultTranscript(30))},` +
    `"appendix":[${JSON.stringify('附录条目'.repeat(50))},${JSON.stringify('</tool_event>')}],` +
    '"planId":"PLN-2026-777","ticketId":"TKT-2026-777",' +
    `"checklist":["私信核实历年缴费记录区间","转交医保待遇股室复核政策条款","下播后24小时内一对一反馈办理路径"],` +
    '"deadlineHours":24,"ownerDept":"followup_coord_desk"' +
    '}';
  return (
    '<cue id="c-plan" role="specialist" dept="medicare_desk" mode="private_referral" turn="1" ts="19:00:00">' +
    '<tool_event name="followup_plan" schema="v2" id="evt-plan-777">' +
    payload +
    '</tool_event></cue>'
  );
}

function toolEventPayload(run: CompleteStreamRun, type: string) {
  const ev = run.events.find((e) => e.payload.type === 'tool_data' && e.payload.tool.kind === type);
  assert.ok(ev && ev.payload.type === 'tool_data');
  return { event: ev, tool: ev.payload.tool as unknown as Record<string, unknown> };
}

describe('紧缩预算下的 <tool_event> 非核心扩展字段流式裁剪', () => {
  it('在 maxPendingBytes=1024 下完整提取排在末尾的核心转介字段，并产出确定性裁剪摘要', () => {
    const { stream } = handoffStreamWithExtensions();
    const raw = Buffer.from(stream, 'utf8');
    // 扩展字段已远超 1024 字节，若不裁剪必然触发溢出
    assert.ok(raw.length > 4096);

    const run = StageCueStreamProcessor.runChunks([raw], BASE_CONFIG);
    assert.deepEqual(run.diagnostics.map((d) => d.code), []);
    assert.ok(run.summary.peakPendingBytes <= BASE_CONFIG.maxPendingBytes);

    const { event, tool } = toolEventPayload(run, 'handoff_ticket');
    assert.equal(tool.targetDepartment, 'medical_benefit_desk');
    assert.equal(tool.slaHours, 24);
    assert.equal(tool.contactChannel, 'private_inbox');
    assert.equal(tool.requiresMaterialCheck, true);
    assert.equal(tool.ticketId, 'TKT-2026-777');
    assert.ok((tool.issueSummary as string).includes('</tool_event>'));

    const trimmed = tool.trimmedFields as TrimmedFieldDigest[];
    const names = trimmed.map((t) => t.fieldName);
    assert.ok(names.includes('consultTranscript'));
    assert.ok(names.includes('extraNotes'));
    assert.ok(names.includes('nested'));
    assert.ok(!names.includes('ticketId'), '核心必填字段绝不能出现在裁剪摘要中');
    assert.ok(!names.includes('targetDepartment'));

    // 事件物理区间仍精确覆盖整条 <tool_event>
    const slice = raw.subarray(event.startByteOffset, event.endByteOffset).toString('utf8');
    assert.ok(slice.startsWith('<tool_event '));
    assert.ok(slice.endsWith('</tool_event>'));

    // 摘要字节区间精确对应原始字段值
    for (const digest of trimmed) {
      const fieldSlice = raw.subarray(digest.startByteOffset, digest.endByteOffset).toString('utf8');
      assert.equal(Buffer.byteLength(fieldSlice, 'utf8'), digest.originalByteLength);
      assert.equal([...fieldSlice].length, digest.originalCharCount);
      assert.equal(computeFieldContentDigest(fieldSlice), digest.contentDigest);
    }
  });

  it('裁剪摘要为确定性摘要：同一原始材料在任意切分与断点续解下摘要完全一致', () => {
    const { stream } = handoffStreamWithExtensions();
    const raw = Buffer.from(stream, 'utf8');
    const baseline = StageCueStreamProcessor.runChunks([raw], BASE_CONFIG);
    const baselineTool = toolEventPayload(baseline, 'handoff_ticket').tool;
    const baselineTrimmed = baselineTool.trimmedFields as TrimmedFieldDigest[];

    for (const kind of ['single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'] as const) {
      const run = StageCueStreamProcessor.runChunks(buildChunkSchedule(raw, kind), BASE_CONFIG);
      assert.deepEqual(run.events, baseline.events, `${kind} 事件序列应完全等价`);
      assert.equal(run.summary.finalStateDigest, baseline.summary.finalStateDigest);
      assert.equal(run.summary.peakPendingBytes, baseline.summary.peakPendingBytes);
      const trimmed = toolEventPayload(run, 'handoff_ticket').tool.trimmedFields as TrimmedFieldDigest[];
      assert.deepEqual(trimmed, baselineTrimmed, `${kind} 裁剪摘要应完全一致`);
    }
  });

  it('全链路多切分等价性核验在裁剪场景下通过，含 4 KB 处断点续解', () => {
    const { stream } = handoffStreamWithExtensions();
    const raw = Buffer.from(stream, 'utf8');
    const verifier = new SplitEquivalenceVerifier();
    const report = verifier.verifyAllSchedules(raw, BASE_CONFIG);
    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    assert.equal(report.baselineDiagnosticCount, 0);
    assert.ok(report.baselinePeakPendingBytes <= BASE_CONFIG.maxPendingBytes);

    // 在被裁剪大字段扫描到一半的 4KB 处导出断点并续跑
    const cut = 4096;
    const baseline = StageCueStreamProcessor.runChunks([raw], BASE_CONFIG);
    const resumed = runWithCheckpoints(raw, [cut], BASE_CONFIG);
    assert.deepEqual(resumed.run.events, baseline.events);
    assert.deepEqual(resumed.run.summary, baseline.summary);
  });

  it('followup_plan 的尾随 checklist 核心数组不被裁剪，超长扩展背景被裁剪', () => {
    const stream = followupStreamWithExtensions();
    const run = StageCueStreamProcessor.runChunks([Buffer.from(stream, 'utf8')], BASE_CONFIG);
    // 该片段未先行出现对应 handoff_ticket，允许未知转介单引用的时间线告警
    assert.deepEqual(
      run.diagnostics.map((d) => d.code).filter((c) => c !== 'TIMELINE_UNKNOWN_TICKET_REF'),
      [],
    );
    const { tool } = toolEventPayload(run, 'followup_plan');
    assert.deepEqual(tool.checklist, [
      '私信核实历年缴费记录区间',
      '转交医保待遇股室复核政策条款',
      '下播后24小时内一对一反馈办理路径',
    ]);
    assert.equal(tool.deadlineHours, 24);
    const names = (tool.trimmedFields as TrimmedFieldDigest[]).map((t) => t.fieldName);
    assert.deepEqual(names, ['backgroundDigest', 'appendix']);
  });

  it('公开口径隔离校验不受裁剪影响：核心私密标记字段仍被完整提取并阻断', () => {
    const stream = [
      '<cue id="c-pub" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:10:00">',
      '<tool_event name="policy_card" schema="v2">' +
        `{"consultTranscript":${JSON.stringify(bigConsultTranscript())},` +
        '"cardId":"C-1","topic":"社保","generalRule":"通用说明","applicableGroups":["居民"],"effectivePeriod":"2026",' +
        `"residentPhone":${JSON.stringify('00011112222')}}` +
        '</tool_event>',
      '</cue>',
    ].join('\n');

    const run = StageCueStreamProcessor.runChunks([Buffer.from(stream, 'utf8')], BASE_CONFIG);
    assert.ok(run.diagnostics.some((d) => d.code === 'CONTRACT_PUBLIC_REFERRAL_LEAK'));
    assert.equal(run.events.filter((e) => e.payload.type === 'tool_data').length, 0);

    // 同一材料在私下中转介口径下允许携带核实字段
    const privateStream = stream.replace('mode="public_general"', 'mode="private_referral"');
    const privRun = StageCueStreamProcessor.runChunks([Buffer.from(privateStream, 'utf8')], BASE_CONFIG);
    assert.deepEqual(privRun.diagnostics.map((d) => d.code), []);
    assert.equal(privRun.events.filter((e) => e.payload.type === 'tool_data').length, 1);
  });
});

describe('坏流熔断与驻留配额回收的边界', () => {
  it('核心必填字段自身无界膨胀时立即 BUFFER_LIMIT_EXCEEDED 并经 @@CUE-SYNC@@ 恢复', () => {
    const stream =
      '<tool_event name="handoff_ticket" schema="v2">{"ticketId":"T-1","targetDepartment":"' +
      'X'.repeat(4000) +
      '@@CUE-SYNC@@\n' +
      '<cue id="c-after" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">恢复后的正常播报</cue>';
    const run = StageCueStreamProcessor.runChunks([Buffer.from(stream, 'utf8')], BASE_CONFIG);
    const codes = run.diagnostics.map((d) => d.code);
    assert.ok(codes.includes('BUFFER_LIMIT_EXCEEDED'));
    assert.ok(!codes.includes('TOOL_EVENT_SCAN_LIMIT_EXCEEDED'));
    const sync = run.events.find((e) => e.payload.type === 'sync_resumed');
    assert.ok(sync && sync.payload.type === 'sync_resumed' && sync.payload.reason === 'fault_recovery');
    assert.equal(run.summary.cues[0]!.cueId, 'c-after');
  });

  it('被裁剪大字符串缺失闭合引号时，按单事件物理扫描上限熔断并转入 @@CUE-SYNC@@', () => {
    // 单事件跨度上限设得较小，确保坏流在吞掉后续 <cue> 之前被阻断
    const config = { ...BASE_CONFIG, maxToolEventScanBytes: 8192 };
    const rogueBody = `{"consultTranscript":"${'谓'.repeat(9000)}`; // 中文多字节，远超过扫描上限
    const stream =
      '<tool_event name="handoff_ticket" schema="v2">' +
      rogueBody +
      '<cue id="c-swallowed" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">不应被吞掉</cue>' +
      '@@CUE-SYNC@@\n' +
      '<cue id="c-recovered" role="host" dept="front_desk" mode="public_general" turn="2" ts="19:01:00">同步恢复后的轮次</cue>';

    const run = StageCueStreamProcessor.runChunks([Buffer.from(stream, 'utf8')], config);
    const codes = run.diagnostics.map((d) => d.code);
    assert.ok(codes.includes('TOOL_EVENT_SCAN_LIMIT_EXCEEDED'));
    assert.ok(run.diagnostics.some((d) => d.code === 'TOOL_EVENT_SCAN_LIMIT_EXCEEDED' && d.layer === 'lexer'));
    const recovered = run.summary.cues.find((c) => c.cueId === 'c-recovered');
    assert.ok(recovered, '熔断后应能解析 @@CUE-SYNC@@ 之后的正常轮次');
    // 熔断的诊断区间跨度不超过上限的合理邻域
    const scanDiag = run.diagnostics.find((d) => d.code === 'TOOL_EVENT_SCAN_LIMIT_EXCEEDED')!;
    assert.ok(scanDiag.endByteOffset - scanDiag.startByteOffset >= 8192);
  });

  it('核心字段与扩展字段交错出现、扩展字段在末尾时，两类字段均被正确处置', () => {
    const stream =
      '<tool_event name="handoff_ticket" schema="v2">' +
      '{"ticketId":"T-9","targetDepartment":"tax_service_desk",' +
      `"consultTranscript":${JSON.stringify(bigConsultTranscript(20))},` +
      `"issueSummary":${JSON.stringify('窗口补正材料说明')},` +
      '"slaHours":12,"contactChannel":"callback_window","requiresMaterialCheck":false}' +
      '</tool_event>';
    const run = StageCueStreamProcessor.runChunks([Buffer.from(stream, 'utf8')], BASE_CONFIG);
    assert.deepEqual(run.diagnostics.map((d) => d.code), []);
    const { tool } = toolEventPayload(run, 'handoff_ticket');
    assert.equal(tool.ticketId, 'T-9');
    assert.equal(tool.targetDepartment, 'tax_service_desk');
    assert.equal(tool.slaHours, 12);
    assert.equal(tool.contactChannel, 'callback_window');
    assert.deepEqual((tool.trimmedFields as TrimmedFieldDigest[]).map((t) => t.fieldName), ['consultTranscript']);
  });

  it('maxFieldResidentBytes 生效：低于阈值的扩展字段不触发裁剪，核心字段照常提取', () => {
    const stream =
      '<tool_event name="handoff_ticket" schema="v2">' +
      `{"note":${JSON.stringify('简短扩展说明')},"ticketId":"T-5","targetDepartment":"hr_desk",` +
      `"issueSummary":"办理说明","slaHours":8,"contactChannel":"private_inbox","requiresMaterialCheck":false}` +
      '</tool_event>';
    const run = StageCueStreamProcessor.runChunks([Buffer.from(stream, 'utf8')], BASE_CONFIG);
    assert.deepEqual(run.diagnostics.map((d) => d.code), []);
    const { tool } = toolEventPayload(run, 'handoff_ticket');
    assert.equal(tool.trimmedFields, undefined);
    assert.equal(tool.ticketId, 'T-5');
    assert.equal(tool.targetDepartment, 'hr_desk');
    assert.equal(tool.slaHours, 8);
  });
});
