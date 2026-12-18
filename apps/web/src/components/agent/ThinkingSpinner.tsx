import { Bot } from 'lucide-react'
import { useState } from 'react'

const THINKING_PHRASES = [
  'picking up daughter from school',
  'consulting the oracle',
  'herding tensors',
  'negotiating with GPUs',
  'bribing the scheduler',
  'reticulating splines',
  'summoning gradients',
  'feeding the model',
  'downloading more RAM',
  'calibrating vibes',
  'propagating backwards',
  'channeling athena',
  'playing hades',
  'playing hades II',
  'counting parameters',
  'getting a life',
  'optimizing coffee intake',
  'walking the computation graph',
  'pondering the manifold',
  'stochastically descending',
  'attention is all I need',
  'you just want attention',
  'tuff baby',
  'This might take 6 or 7 tries',
  'warming up neurons',
  'asking the elders',
]

export function ThinkingSpinner() {
  const [phrase] = useState(() => THINKING_PHRASES[Math.floor(Math.random() * THINKING_PHRASES.length)])

  return (
    <>
      <style>{`
        @keyframes bounce-dot {
          0%, 80%, 100% { transform: translateY(0); }
          40% { transform: translateY(-4px); }
        }
      `}</style>
      <Bot className="inline-block w-4 h-4 text-athena-400 mr-1.5 -mt-0.5 align-middle" />
      <span>{phrase}</span>
      <span className="inline-flex ml-1.5 gap-[1px]">
        {[0, 150, 300].map((delay) => (
          <span
            key={delay}
            className="inline-block text-athena-400"
            style={{ animation: 'bounce-dot 1.2s ease-in-out infinite', animationDelay: `${delay}ms` }}
          >
            .
          </span>
        ))}
      </span>
    </>
  )
}
