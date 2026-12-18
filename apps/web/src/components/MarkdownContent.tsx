import ReactMarkdown, { type Components } from 'react-markdown'
import { ReferenceLink } from '@/components/references/ReferenceLink'
import { isReferenceUrl, type ReferenceTarget } from '@/api/references'
import { remarkReferenceLinks } from '@/components/references/remarkReferenceLinks'
import remarkGfm from 'remark-gfm'
import remarkBreaks from 'remark-breaks'
import remarkMath from 'remark-math'
import rehypeKatex from 'rehype-katex'

const components: Components = {
  a: function MarkdownLink({ href, children, ...props }) {
    delete props.node
    return href && isReferenceUrl(href) ? <ReferenceLink href={href}>{children}</ReferenceLink> : href ? <a href={href} {...props}>{children}</a> : <span>{children}</span>
  },
}

/** Shared presentation for authored Markdown in agent and notes. */
export default function MarkdownContent({ content }: { content: string }) {
  return (
    <div className="agent-prose max-w-none break-words">
      <ReactMarkdown
        remarkPlugins={[remarkGfm, remarkBreaks, remarkMath]}
        rehypePlugins={[rehypeKatex]}
        components={components}
      >
        {content}
      </ReactMarkdown>
    </div>
  )
}

const footerComponents: Components = {
  p: ({ children }) => <div className="flex flex-wrap gap-2">{children}</div>,
  a: ({ href }) => href ? <ReferenceLink href={href} inline={false} /> : null,
}

export function MarkdownReferenceLinks({ content, targets }: { content: string; targets: ReferenceTarget[] }) {
  return <ReactMarkdown
    remarkPlugins={[remarkGfm, remarkBreaks, remarkMath, [remarkReferenceLinks, { targets }]]}
    components={footerComponents}
  >{content}</ReactMarkdown>
}
