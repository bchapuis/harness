// The deterministic JavaScript environment the runner installs before a
// user script (agent-sandbox §5.2, S2); lib.rs embeds it with include_str!.
// Every nondeterministic source a stock engine offers is replaced by a
// function of the host seed.
(() => {
  // Seeded xorshift64*: Math.random becomes a function of the host seed.
  // __seed() returns the u64 seed as a decimal string, losslessly; an f64
  // would collapse seeds that differ below 2^-52 mantissa precision, and the
  // host's seeds span the full 64-bit range.
  // xorshift stays at zero, so that one seed gives way.
  const mask = 0xffffffffffffffffn;
  let s = BigInt(__seed()) || mask;
  Math.random = function () {
    s ^= (s << 13n) & mask;
    s ^= s >> 7n;
    s ^= (s << 17n) & mask;
    // xorshift64* output stage, then the 53 high bits to a double in [0, 1).
    const x = (s * 0x2545f4914f6cdd1dn) & mask;
    return Number(x >> 11n) / 9007199254740992;
  };

  // Frozen clock: time does not advance (documented in the tool). The engine's
  // own clocks, `performance` and the constructor behind `Date.prototype`, go.
  const EPOCH = 1700000000000;
  const RealDate = Date;
  function FrozenDate(...args) {
    if (!new.target) return new RealDate(EPOCH).toString();
    if (args.length === 0) return new RealDate(EPOCH);
    return new RealDate(...args);
  }
  FrozenDate.now = () => EPOCH;
  FrozenDate.prototype = RealDate.prototype;
  FrozenDate.prototype.constructor = FrozenDate;
  FrozenDate.UTC = RealDate.UTC;
  FrozenDate.parse = RealDate.parse;
  globalThis.Date = FrozenDate;
  delete globalThis.performance;

  // The host takes UTF-8, which cannot hold half of a surrogate pair: such a
  // half becomes U+FFFD, as in any encoder.
  const text = (value) => String(value).toWellFormed();
  const line = __console_write;
  const print = (...a) => line(a.map(text).join(' '));
  globalThis.console = { log: print, warn: print, error: print, info: print };

  const [read, write] = [__workspace_read, __workspace_write];
  globalThis.workspace = {
    read: (path) => read(text(path)) ?? null,
    write: (path, content) => write(text(path), text(content)),
  };

  globalThis.input = JSON.parse(__input_json);

  // The script sees what is documented, and not how it is made.
  delete globalThis.__seed;
  delete globalThis.__console_write;
  delete globalThis.__workspace_read;
  delete globalThis.__workspace_write;
  delete globalThis.__input_json;
})();
