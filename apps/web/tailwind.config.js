import { sharedTheme } from '../../packages/athena-frontend/tokens.js'

/** @type {import('tailwindcss').Config} */
export default {
  content: [
    "./index.html",
    "./src/**/*.{js,ts,jsx,tsx}",
    "../../packages/athena-frontend/**/*.{js,ts,jsx,tsx}",
  ],
  theme: {
    extend: {
      ...sharedTheme,
      animation: { ...sharedTheme.animation, indeterminate: 'indeterminate 1.5s ease-in-out infinite' },
      keyframes: {
        ...sharedTheme.keyframes,
        indeterminate: { '0%': { transform: 'translateX(-100%)' }, '100%': { transform: 'translateX(250%)' } },
      },
    },
  },
  plugins: [],
}
