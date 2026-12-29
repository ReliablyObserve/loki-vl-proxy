// Judging the answers of a Drilldown field card when Grafana splits the view
// into day pieces (drilldown-field-bounds.spec.ts). Drilldown merges the
// pieces' answers, so a piece is judged against the fixture rows its own
// window holds, never the last answer to arrive: an empty oldest piece of a
// 48h view, answered last, once replaced the full answers before it.

export type PieceFrame = {
  schema?: { fields?: Array<{ labels?: Record<string, string> }>; meta?: { notices?: Array<{ text?: string }> } };
  data?: { values?: number[][] };
};

// A piece whose answer holds values.
export type Piece = { from: number; to: number; frames: number; warnings: number; labels: string[]; populated: boolean };

// A piece whose answer holds no value.
export type EmptyPiece = { ref: string; from: number; to: number };

// readPiece reads one answer of the field `ref` for the window [from, to].
export function readPiece(ref: string, from: number, to: number, frames: PieceFrame[]): Piece | EmptyPiece {
  if (frames.every(f => (f.data?.values?.[1]?.length || 0) === 0)) return { ref, from, to };
  return {
    from, to,
    frames: frames.length,
    warnings: frames.flatMap(f => f.schema?.meta?.notices || []).filter(n => /returning partial results/.test(n.text || "")).length,
    labels: frames.map(f => f.schema?.fields?.find(field => field.labels?.[ref])?.labels?.[ref] || "").sort(),
    populated: frames.every(f => (f.data?.values?.[1]?.length || 0) > 0
      && f.data!.values![1].every(value => Number.isFinite(value) && value > 0)),
  };
}

export function isEmptyPiece(piece: Piece | EmptyPiece): piece is EmptyPiece {
  return !("frames" in piece);
}

// pieceProblems lists what the pieces of one field answered wrong. Every
// cohort of the fixture carries every value, so a piece whose answer holds
// values must hold all of them: `expectedFrames` series (the limit's 1000
// with a partial-results notice when `partial`), and otherwise exactly
// `expectedLabels`, each with finite, positive counts. A piece that answered
// no value must have a window without fixture rows (`stamps`, milliseconds).
export function pieceProblems(field: string, pieces: Piece[], empty: EmptyPiece[], stamps: number[],
  expectedFrames: number, partial: boolean, expectedLabels: string[]): string[] {
  const problems: string[] = [];
  const window = (p: { from: number; to: number }) => `${field} piece ${new Date(p.from).toISOString()} to ${new Date(p.to).toISOString()}`;
  if (pieces.length === 0) problems.push(`${field}: no piece answered values`);
  for (const piece of pieces) {
    if (piece.frames !== expectedFrames) problems.push(`${window(piece)}: ${piece.frames} series, want ${expectedFrames}`);
    if (partial && piece.warnings === 0) problems.push(`${window(piece)}: no partial-results notice`);
    if (!partial && piece.warnings > 0) problems.push(`${window(piece)}: a partial-results notice on a full answer`);
    if (!partial && JSON.stringify(piece.labels) !== JSON.stringify(expectedLabels)) {
      problems.push(`${window(piece)}: the values differ from the fixture's, once each`);
    }
    if (!piece.populated) problems.push(`${window(piece)}: a series without finite, positive counts`);
  }
  for (const piece of empty.filter(p => p.ref === field)) {
    const held = stamps.filter(ts => ts >= piece.from && ts <= piece.to).length;
    if (held > 0) problems.push(`${window(piece)}: no value answered for a window holding ${held} fixture rows`);
  }
  return problems;
}
