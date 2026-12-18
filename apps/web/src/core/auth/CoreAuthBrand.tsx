import { Link } from 'react-router-dom'

export default function CoreAuthBrand() {
  return (
    <Link
      to="/app/labs"
      aria-label="AthenaLabs home"
      className="group mx-auto block w-fit font-mono text-xl font-semibold tracking-tight text-fg transition-colors hover:text-athena-400 sm:text-2xl"
    >
      athena<span className="text-athena-400 transition-colors group-hover:text-fg">labs</span>
    </Link>
  )
}
