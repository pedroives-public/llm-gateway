import { vi } from "vitest";

export interface BodyReads {
  /**
   * True when at least one read has ended and exactly one is still waiting:
   * the reader consumed what the upstream sent and is parked on the next read.
   */
  readonly parkedAfterFirstChunk: () => boolean;
}

// Counts the reads of every stream reader until vi.restoreAllMocks(), so a
// scene can wait for the read it needs instead of sleeping and assuming that
// the read has started. Each call still goes to the runtime's own read.
export function trackBodyReads(): BodyReads {
  let started = 0;
  let ended = 0;
  const countEnd = (): void => {
    ended += 1;
  };

  const runtimeRead = ReadableStreamDefaultReader.prototype.read;
  vi.spyOn(ReadableStreamDefaultReader.prototype, "read").mockImplementation(
    function (this: ReadableStreamDefaultReader<unknown>) {
      started += 1;
      const read = runtimeRead.call(this);
      void read.then(countEnd, countEnd);
      return read;
    },
  );

  return {
    parkedAfterFirstChunk: () => ended >= 1 && started === ended + 1,
  };
}
