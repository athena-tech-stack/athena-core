import { createReadStream, existsSync, readFileSync, statSync } from 'node:fs'
import { createServer, type ServerOptions } from 'node:https'
import path from 'node:path'
import { createProxyServer } from 'http-proxy-3'
import type { Plugin, UserConfig } from 'vite'

interface DocsManifestVideoEntry {
  id: string
  sourceFile: string
  version: string
}

interface DocsManifestNavNode {
  page?: { video?: DocsManifestVideoEntry }
  items?: DocsManifestNavNode[]
}

function collectManifestVideos(nodes: DocsManifestNavNode[]): DocsManifestVideoEntry[] {
  return nodes.flatMap((node) => [
    ...(node.page?.video ? [node.page.video] : []),
    ...(node.items ? collectManifestVideos(node.items) : []),
  ])
}

function createLocalMediaPlugin(repoRoot: string): Plugin {
  const manifestPath = path.join(
    repoRoot,
    'packages/athena-core-control/catalog/docs/manifest.json',
  )
  const rendersDir = path.join(repoRoot, 'media/renders')
  const blogDir = path.join(repoRoot, 'media/blog')

  const blogContentType = (filePath: string): string => {
    const ext = path.extname(filePath).toLowerCase()
    if (ext === '.json') return 'application/json; charset=utf-8'
    if (ext === '.html') return 'text/html; charset=utf-8'
    if (ext === '.md') return 'text/markdown; charset=utf-8'
    if (ext === '.css') return 'text/css; charset=utf-8'
    if (ext === '.js') return 'text/javascript; charset=utf-8'
    if (ext === '.svg') return 'image/svg+xml'
    if (ext === '.png') return 'image/png'
    if (ext === '.jpg' || ext === '.jpeg') return 'image/jpeg'
    if (ext === '.webp') return 'image/webp'
    return 'application/octet-stream'
  }

  return {
    name: 'athena-local-homepage-media',
    configureServer(server) {
      server.middlewares.use('/media/blog/', (req, res, next) => {
        if (req.method !== 'GET' && req.method !== 'HEAD') {
          next()
          return
        }
        const requestPath = decodeURIComponent((req.url ?? '').split('?')[0].replace(/^\/+/, ''))
        const resolved = path.resolve(blogDir, requestPath)
        const relative = path.relative(blogDir, resolved)
        if (relative.startsWith('..') || path.isAbsolute(relative) || !existsSync(resolved) || statSync(resolved).isDirectory()) {
          res.statusCode = 404
          res.end('Local blog asset not found')
          return
        }
        res.statusCode = 200
        res.setHeader('Content-Security-Policy', 'sandbox allow-scripts allow-popups')
        res.setHeader('X-Content-Type-Options', 'nosniff')
        res.setHeader('Content-Type', blogContentType(resolved))
        res.setHeader('Cache-Control', 'no-store')
        if (req.method === 'HEAD') {
          res.end()
          return
        }
        createReadStream(resolved).pipe(res)
      })

      server.middlewares.use('/media/homepage/', (req, res, next) => {
        if (req.method !== 'GET' && req.method !== 'HEAD') {
          next()
          return
        }
        const requestPath = (req.url ?? '').split('?')[0].replace(/^\/+/, '')
        if (!existsSync(manifestPath)) {
          next()
          return
        }
        const manifest = JSON.parse(
          readFileSync(manifestPath, 'utf-8'),
        ) as { nav?: DocsManifestNavNode[] }
        const clips = collectManifestVideos(manifest.nav ?? [])
        const extension = requestPath.endsWith('.jpg') ? 'jpg' : 'mp4'
        const matched = clips.find((clip) => `${clip.id}-${clip.version}.${extension}` === requestPath)
        if (!matched) {
          res.statusCode = 404
          res.end('Local media asset not found')
          return
        }
        const filePath = path.join(rendersDir, matched.sourceFile.replace(/\.mp4$/, `.${extension}`))
        if (!existsSync(filePath)) {
          res.statusCode = 404
          res.end('Local media clip not found in media/renders')
          return
        }
        const stat = statSync(filePath)
        const total = stat.size
        const range = req.headers.range
        res.setHeader('Content-Type', extension === 'jpg' ? 'image/jpeg' : 'video/mp4')
        res.setHeader('Accept-Ranges', 'bytes')
        res.setHeader('Cache-Control', 'no-store')
        if (range) {
          const match = /^bytes=(\d*)-(\d*)$/.exec(range)
          if (!match || (!match[1] && !match[2])) {
            res.statusCode = 416
            res.setHeader('Content-Range', `bytes */${total}`)
            res.end()
            return
          }
          const suffixLength = match[1] ? null : Number(match[2])
          const start = suffixLength === null ? Number(match[1]) : Math.max(0, total - suffixLength)
          const end = suffixLength === null && match[2] ? Math.min(Number(match[2]), total - 1) : total - 1
          if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end)
            || (suffixLength !== null && (!Number.isSafeInteger(suffixLength) || suffixLength <= 0))
            || start > end || start >= total) {
            res.statusCode = 416
            res.setHeader('Content-Range', `bytes */${total}`)
            res.end()
            return
          }
          res.statusCode = 206
          res.setHeader('Content-Range', `bytes ${start}-${end}/${total}`)
          res.setHeader('Content-Length', String(end - start + 1))
          if (req.method === 'HEAD') {
            res.end()
            return
          }
          createReadStream(filePath, { start, end }).pipe(res)
          return
        }
        res.statusCode = 200
        res.setHeader('Content-Length', String(total))
        if (req.method === 'HEAD') {
          res.end()
          return
        }
        createReadStream(filePath).pipe(res)
      })
    },
  }
}

export function createLocalHttpsProxy(https: ServerOptions, target: string) {
  // Host belongs to the public origin: the edge uses it for inspector isolation,
  // and object storage includes it in the signed request. Never rewrite it.
  const proxy = createProxyServer({ target, changeOrigin: false })
  return createServer(https, (request, response) => {
    proxy.web(request, response, (error) => {
      if (response.headersSent) response.destroy(error)
      else response.writeHead(502).end('Local HTTPS proxy could not reach its upstream.')
    })
  })
}

// Only the local development entrypoint loads certificates or opens this listener.
export function localDevConfig(repoRoot: string): UserConfig {
  const certDir = path.join(repoRoot, '.cache/dev-tls')
  const certFile = path.join(certDir, 'localhost.pem')
  const keyFile = path.join(certDir, 'localhost-key.pem')
  if (!existsSync(certFile) || !existsSync(keyFile)) {
    throw new Error('Local HTTPS certificate missing. Run bash scripts/dev-web-cert.sh from the repository root.')
  }
  const https = { cert: readFileSync(certFile), key: readFileSync(keyFile) }
  const target = 'https://127.0.0.1:8000'

  const servers: ReturnType<typeof createServer>[] = []
  const closeProxies = async () => {
    await Promise.all(servers.splice(0).map(async (server) => {
      server.closeAllConnections()
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }))
  }
  const localOrigins: Plugin = {
    name: 'athena-local-https-origins',
    async configureServer() {
      try {
        for (const [port, upstream] of [
          [3002, target],
          [3003, 'http://127.0.0.1:9000'],
        ] as const) {
          const server = createLocalHttpsProxy(https, upstream)
          servers.push(server)
          await new Promise<void>((resolve, reject) => {
            server.once('error', reject)
            server.listen(port, 'localhost', resolve)
          })
        }
      } catch (error) {
        await closeProxies()
        throw error
      }
    },
    closeBundle: closeProxies,
  }

  return {
    plugins: [localOrigins, createLocalMediaPlugin(repoRoot)],
    server: {
      host: 'localhost',
      port: 3000,
      strictPort: true,
      https,
      fs: { allow: [repoRoot] },
      proxy: {
        '/mcp': { target, changeOrigin: true },
        '/.well-known/oauth-': { target, changeOrigin: true },
        '/api': { target, changeOrigin: true, ws: true },
        '/athena.': { target, changeOrigin: true },
      },
    },
  }
}
