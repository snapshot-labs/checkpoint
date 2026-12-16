import { CustomJsonRpcError } from './types';

type Range = {
  from: number;
  to: number;
};

export function getRangeHint(err: unknown, currentRange: Range): Range | null {
  if (!(err instanceof CustomJsonRpcError)) {
    return null;
  }

  // Infura (code: -32005)
  if (err.code === -32005 && err.data?.from && err.data?.to) {
    const from = parseInt(err.data.from, 16);
    const to = parseInt(err.data.to, 16);

    // A range that starts elsewhere would skip blocks or fetch them twice,
    // and one that does not end earlier would be requested forever.
    if (from === currentRange.from && to >= from && to < currentRange.to) {
      return {
        from,
        to
      };
    }

    return null;
  }

  // Ankr (code: -32062): Block range is too large
  // Edge RPC (code: -32012): getLogs request exceeded max allowed range
  if (err.code === -32062 || err.code === -32012) {
    // We have no range in the error data, so we return the current range, but half as long
    if (currentRange.from === currentRange.to) {
      return null;
    }

    return {
      from: currentRange.from,
      to:
        currentRange.from +
        Math.floor((currentRange.to - currentRange.from) / 2)
    };
  }

  return null;
}
