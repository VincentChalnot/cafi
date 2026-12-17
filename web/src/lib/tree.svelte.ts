import { unwrap, type Api, type Folder } from './api';

const PAGE = 500;

/** A folder of the navigable tree; its children load on demand. */
export class TreeNode {
  folder = $state<Folder>() as Folder;
  children = $state<TreeNode[]>([]);
  total = $state(0);
  expanded = $state(false);
  loading = $state(false);
  error = $state('');

  constructor(folder: Folder) {
    this.folder = folder;
  }

  get expandable(): boolean {
    return this.folder.folder_count > 0;
  }

  async loadChildren(api: Api, signal?: AbortSignal, more = false): Promise<void> {
    if (this.loading) return;
    this.loading = true;
    this.error = '';
    try {
      const offset = more ? this.children.length : 0;
      const res = unwrap(
        await api.GET('/api/v1/folders/{id}/children', {
          params: { path: { id: this.folder.id }, query: { order: 'name', limit: PAGE, offset } },
          signal,
        }),
      );
      const kids = res.folders.map((f) => new TreeNode(f));
      this.children = more ? [...this.children, ...kids] : kids;
      this.total = res.total;
    } catch (e) {
      if (!signal?.aborted) this.error = e instanceof Error ? e.message : String(e);
    } finally {
      this.loading = false;
    }
  }

  async toggle(api: Api): Promise<void> {
    this.expanded = !this.expanded;
    if (this.expanded && this.children.length === 0) await this.loadChildren(api);
  }

  /** Expands the chain of folders down to path (a/b/c) as far as it is found. */
  async reveal(api: Api, path: string, signal: AbortSignal): Promise<TreeNode> {
    let node: TreeNode = this;
    const prefix = this.folder.path;
    const rel = prefix === '' ? path : path.slice(prefix.length + 1);
    for (const seg of rel.split('/').filter(Boolean)) {
      signal.throwIfAborted();
      if (node.children.length === 0) await node.loadChildren(api, signal);
      node.expanded = true;
      let next = node.children.find((c) => c.folder.name === seg);
      while (!next && !node.loading && !node.error && node.children.length < node.total) {
        signal.throwIfAborted();
        await node.loadChildren(api, signal, true);
        next = node.children.find((c) => c.folder.name === seg);
      }
      if (!next) break;
      node = next;
    }
    return node;
  }
}
