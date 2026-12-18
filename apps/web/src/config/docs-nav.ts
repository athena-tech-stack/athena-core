import manifest from '../../../../packages/athena-core-control/catalog/docs/manifest.json' with { type: 'json' }

export interface DocFeatureVideo {
  id: string
  sourceFile: string
  version: string
}

export interface DocPageMeta {
  slug: string
  source: string
  external_docs?: boolean
  description?: string
  video?: DocFeatureVideo
}

export interface DocFeatureEntry {
  slug: string
  href: string
  title: string
  description: string
  video?: DocFeatureVideo
}

export interface FeatureDocClip {
  id: string
  slug: string
  href: string
  title: string
  description: string
  sourceFile: string
  version: string
}

export function featureVideoUrl(clip: Pick<FeatureDocClip, 'id' | 'version'>): string {
  return `/media/homepage/${clip.id}-${clip.version}.mp4`
}

export function featurePosterUrl(clip: Pick<FeatureDocClip, 'id' | 'version'>): string {
  return `/media/homepage/${clip.id}-${clip.version}.jpg`
}

interface ManifestNavEntry {
  title: string
  page?: DocPageMeta
  items?: ManifestNavEntry[]
}

export interface NavItem {
  title: string
  href?: string
  items?: NavItem[]
}

function toNavItems(entries: ManifestNavEntry[]): NavItem[] {
  return entries.map((entry) => ({
    title: entry.title,
    ...(entry.page ? { href: `/docs/${entry.page.slug}` } : {}),
    ...(entry.items ? { items: toNavItems(entry.items) } : {}),
  }))
}

function flattenPages(entries: ManifestNavEntry[]): DocPageMeta[] {
  return entries.flatMap((entry) => [
    ...(entry.page ? [entry.page] : []),
    ...(entry.items ? flattenPages(entry.items) : []),
  ])
}

function collectFeatureClips(entries: ManifestNavEntry[]): FeatureDocClip[] {
  return entries.flatMap((entry) => {
    const current: FeatureDocClip[] =
      entry.page?.video
        ? [
            {
              id: entry.page.video.id,
              slug: entry.page.slug,
              href: `/docs/${entry.page.slug}`,
              title: entry.title,
              description: entry.page.description ?? '',
              sourceFile: entry.page.video.sourceFile,
              version: entry.page.video.version,
            },
          ]
        : []
    return [...current, ...(entry.items ? collectFeatureClips(entry.items) : [])]
  })
}

function collectSectionPages(
  entries: ManifestNavEntry[],
  sectionTitle: string,
  indexSlug: string,
): DocFeatureEntry[] {
  const section = entries.find((entry) => entry.title === sectionTitle)
  return (section?.items ?? [])
    .filter((entry): entry is ManifestNavEntry & { page: DocPageMeta } =>
      Boolean(entry.page && entry.page.slug !== indexSlug),
    )
    .map((entry) => ({
      slug: entry.page.slug,
      href: `/docs/${entry.page.slug}`,
      title: entry.title,
      description: entry.page.description ?? '',
      ...(entry.page.video ? { video: entry.page.video } : {}),
    }))
}

const manifestNav = manifest.nav as ManifestNavEntry[]

export const docsNav: NavItem[] = toNavItems(manifestNav)

export const docsManifestPages: DocPageMeta[] = flattenPages(manifestNav)

export const docsFeatures: readonly DocFeatureEntry[] = collectSectionPages(
  manifestNav,
  'Features',
  'features',
)

export const docsSdkPages: readonly DocFeatureEntry[] = collectSectionPages(
  manifestNav,
  'Python SDK',
  'sdk',
)

export const docsFeatureClips: readonly FeatureDocClip[] = collectFeatureClips(manifestNav)

const featureClipBySlug = new Map<string, FeatureDocClip>(
  docsFeatureClips.map((clip) => [clip.slug, clip]),
)

export function getFeatureClipForSlug(slug: string): FeatureDocClip | undefined {
  return featureClipBySlug.get(slug)
}

function findDocsNavItem(pathname: string, items: NavItem[]): NavItem | undefined {
  for (const item of items) {
    if (item.href === pathname) return item
    if (item.items) {
      const match = findDocsNavItem(pathname, item.items)
      if (match) return match
    }
  }
  return undefined
}

export function getDocsPageTitle(pathname: string): string {
  return findDocsNavItem(pathname, docsNav)?.title ?? 'Documentation'
}

export function getDocsPageSection(pathname: string): string | null {
  for (const item of docsNav) {
    if (item.href === pathname) return null
    if (item.items && findDocsNavItem(pathname, item.items)) {
      return item.title
    }
  }
  return null
}

function flattenNavLinks(items: NavItem[]): Array<{ title: string; href: string }> {
  return items.flatMap((item) => [
    ...(item.href ? [{ title: item.title, href: item.href }] : []),
    ...(item.items ? flattenNavLinks(item.items) : []),
  ])
}

const flatDocsLinks = flattenNavLinks(docsNav)

export function getDocsPageNeighbors(pathname: string): {
  prev: { title: string; href: string } | null
  next: { title: string; href: string } | null
} {
  const index = flatDocsLinks.findIndex((item) => item.href === pathname)
  if (index === -1) return { prev: null, next: null }
  return {
    prev: index > 0 ? flatDocsLinks[index - 1] : null,
    next: index < flatDocsLinks.length - 1 ? flatDocsLinks[index + 1] : null,
  }
}
