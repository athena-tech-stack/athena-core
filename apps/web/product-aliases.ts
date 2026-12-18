import path from 'path'

type Alias = {
  find: string
  replacement: string
}

const PRODUCT_SURFACE_FILES: Array<[string, 'ts' | 'tsx']> = [
  ['auth', 'tsx'],
  ['profile', 'tsx'],
  ['settings', 'tsx'],
  ['settingsModel', 'ts'],
  ['shellPlatformBudget', 'tsx'],
  ['teamBilling', 'tsx'],
  ['teamLimitMessages', 'ts'],
]

export function productSurfaceAliases(srcRoot: string): Alias[] {
  const surfaceRoot = path.resolve(srcRoot, 'core/surfaces')
  return PRODUCT_SURFACE_FILES.map(([name, extension]) => ({
    find: '@product/surfaces/' + name,
    replacement: path.resolve(surfaceRoot, name + '.' + extension),
  }))
}
