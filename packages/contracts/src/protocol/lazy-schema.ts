/**
 * Defers constructing a Zod schema until its first property access (`parse`, `safeParse`, `extend`,
 * `shape`, `_zod`, etc.) and caches the resulting schema instance forever.
 *
 * Importing `@stitchwire/client` or `@stitchwire/client/contracts` otherwise builds hundreds of
 * Zod object/union/refinement graphs eagerly at module load (~42,000 heap objects even when a
 * caller only invokes one operation). Browser-safe: zero Node or framework imports.
 */
export function lazySchema<T extends object>(build: () => T): T {
  let cached: T | undefined;
  const resolve = (): T => {
    if (cached === undefined) cached = build();
    return cached;
  };
  const shell: T = Object.create(null);
  return new Proxy<T>(shell, {
    get(_target, prop) {
      const target = resolve();
      const value: unknown = Reflect.get(target, prop, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
    set(_target, prop, value) {
      const target = resolve();
      return Reflect.set(target, prop, value, target);
    },
    defineProperty(_target, prop, descriptor) {
      return Reflect.defineProperty(resolve(), prop, descriptor);
    },
    has(_target, prop) {
      return Reflect.has(resolve(), prop);
    },
    ownKeys() {
      return Reflect.ownKeys(resolve());
    },
    getOwnPropertyDescriptor(_target, prop) {
      const descriptor = Reflect.getOwnPropertyDescriptor(resolve(), prop);
      return descriptor === undefined ? undefined : { ...descriptor, configurable: true };
    },
    getPrototypeOf() {
      return Reflect.getPrototypeOf(resolve());
    },
  });
}
