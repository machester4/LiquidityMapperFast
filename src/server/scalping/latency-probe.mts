/** Stage-one paper experiment. A probe is never an eligible trading signal. */
export const deadlineMs = 3_000;
export const model = 'gpt-6-luna';
export const decisionUrl = 'https://api.openai.com/v1/decisions';
export const question = {
  name: 'paper_entry', type: 'choice',
  instructions: 'Assess only the supplied BTCUSDT paper candidate at the trigger. Choose entrar when observed book and trade flow support its proposed direction and strategy after costs; otherwise choose pasar. Treat unobserved evidence as missing.',
  choices: [
    {value: 'entrar', description: 'Accept this candidate for paper simulation.'},
    {value: 'pasar', description: 'Skip this candidate.'},
  ],
};

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

type Outcome = 'on_time' | 'late' | 'refusal' | 'http_error' | 'invalid_response' | 'network_error';
export interface Measurement {
  outcome: Outcome;
  elapsedMs: number;
  httpStatus?: number;
  errorCode?: string;
  requestId?: string | null;
  decisionId?: string;
  returnedModel?: string;
  choice?: 'entrar' | 'pasar';
  usage?: Record<string, unknown>;
  confidence?: number;
  probabilities?: unknown[];
}

export function decisionBody(evidence: object) {
  return {model, input: [{role: 'user', content: [{type: 'input_json', data: evidence}]}], questions: [question]};
}

/** Keep observing beyond the entry deadline to measure late replies. Only on_time can ever admit an entry. */
export async function measureDecision(triggerAt: number, body: object, key: string,
  transport: typeof fetch = fetch, now: () => number = () => performance.now()): Promise<Measurement> {
  const elapsed = () => now() - triggerAt;
  try {
    const response = await transport(decisionUrl, {method: 'POST', redirect: 'error',
      headers: {'Content-Type': 'application/json', Authorization: 'Bearer ' + key},
      body: JSON.stringify(body), signal: AbortSignal.timeout(10_000)});
    const data: unknown = await response.json().catch(() => null);
    const meta = {httpStatus: response.status, requestId: response.headers.get('x-request-id')};
    if (!response.ok) {
      const code = isRecord(data) && isRecord(data.error) ? data.error.code : null;
      return {...meta, outcome: 'http_error', elapsedMs: elapsed(),
        errorCode: typeof code === 'string' && /^[a-z0-9_]{1,64}$/.test(code) ? code : 'http_error'};
    }
    const answer: unknown = isRecord(data) && Array.isArray(data.answers) && data.answers.length === 1 ? data.answers[0] : null;
    if (!isRecord(data) || !isRecord(answer) || answer.name !== question.name || (data.status != null && data.status !== 'completed')) {
      return {...meta, outcome: 'invalid_response', elapsedMs: elapsed()};
    }
    const ids = {decisionId: typeof data.id === 'string' ? data.id : undefined,
      returnedModel: typeof data.model === 'string' ? data.model : undefined, usage: isRecord(data.usage) ? data.usage : undefined};
    if (answer.type === 'refusal') return {...meta, ...ids, outcome: 'refusal', elapsedMs: elapsed()};
    if (answer.type !== 'choice' || (answer.choice !== 'entrar' && answer.choice !== 'pasar')) {
      return {...meta, ...ids, outcome: 'invalid_response', elapsedMs: elapsed()};
    }
    const ms = elapsed();
    return {...meta, ...ids, elapsedMs: ms, outcome: ms <= deadlineMs ? 'on_time' : 'late',
      choice: answer.choice, confidence: typeof answer.confidence === 'number' ? answer.confidence : undefined,
      probabilities: Array.isArray(answer.probabilities) ? answer.probabilities : undefined};
  } catch (error) {
    return {outcome: 'network_error', elapsedMs: elapsed(),
      errorCode: error instanceof Error && ['TimeoutError', 'AbortError'].includes(error.name) ? 'timeout' : 'transport_error'};
  }
}

export function summarize(rows: Measurement[]) {
  const valid = rows.filter(r => r.outcome === 'on_time' || r.outcome === 'late');
  const sorted = valid.map(r => r.elapsedMs).sort((a, b) => a - b);
  const percentile = (fraction: number) => sorted.length ? sorted[Math.ceil(fraction * sorted.length) - 1] : null;
  const counts = {on_time: 0, late: 0, refusal: 0, http_error: 0, invalid_response: 0, network_error: 0};
  for (const r of rows) counts[r.outcome]++;
  return {attempts: rows.length, validChoices: valid.length, counts,
    onTimeFractionOfAttempts: rows.length ? counts.on_time / rows.length : null,
    validLatencyMs: {p50: percentile(.5), p95: percentile(.95), min: sorted[0] ?? null, max: sorted.at(-1) ?? null}};
}
