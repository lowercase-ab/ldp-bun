import type { Catalog, CatalogSnapshot, SearchQuery } from './types.ts';

/** Run `fn` in a snapshot of `catalog`, and close it afterwards. */
export async function runInSnapshot<T>(
  catalog: Catalog,
  take: () => Promise<{ id: string; idleTimeoutMs: number }>,
  close: (id: string) => Promise<unknown>,
  fn: (snap: CatalogSnapshot) => Promise<T>,
): Promise<T> {
  const { id, idleTimeoutMs } = await take();
  const snap = {
    id,
    idleTimeoutMs,
    collection: (nameOrDef: string) => {
      const live = catalog.collection(nameOrDef);
      return {
        catalog: live.catalog,
        name: live.name,
        search: (query: SearchQuery = {}) => live.search({ ...query, snapshot: id }),
      };
    },
  } as CatalogSnapshot;
  try {
    return await fn(snap);
  } finally {
    // One that cannot be closed ends by itself.
    await close(id).catch(() => {});
  }
}
