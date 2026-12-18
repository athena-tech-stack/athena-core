import { isReferenceUrl, type ReferenceTarget } from '@/api/references'

interface MarkdownNode {
  type: string
  children?: MarkdownNode[]
  url?: string
  identifier?: string
}

/** Project the footer from actual Markdown links, preserving their full view URLs. */
export function remarkReferenceLinks({ targets }: { targets: ReferenceTarget[] }) {
  return (tree: MarkdownNode) => {
    const definitions = new Map<string, string>()
    const links = new Map<string, string>()
    const visit = (node: MarkdownNode, action: (node: MarkdownNode) => void) => {
      if (node.type === 'image' || node.type === 'imageReference') return
      action(node)
      node.children?.forEach(child => visit(child, action))
    }
    visit(tree, node => {
      if (node.type === 'definition' && node.identifier && node.url) {
        const key = node.identifier.toLowerCase()
        if (!definitions.has(key)) definitions.set(key, node.url)
      }
    })
    visit(tree, node => {
      const href = node.type === 'link' ? node.url
        : node.type === 'linkReference' && node.identifier ? definitions.get(node.identifier.toLowerCase()) : undefined
      if (!href || !isReferenceUrl(href)) return
      const path = new URL(href).pathname.split('/')
      const identity = `${path.at(-2)}:${path.at(-1)}`
      if (!links.has(identity)) links.set(identity, href)
    })
    tree.children = [{ type: 'paragraph', children: targets.flatMap(target => {
      const url = links.get(`${target.type}:${target.id}`)
      return url ? [{ type: 'link', url, children: [] }] : []
    }) }]
  }
}
