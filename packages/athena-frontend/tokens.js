// Shared application foundations. Semantic state mappings stay with callers.
export const sharedTheme = {
  "colors": {
    "athena": {
      "50": "#FFFDF5",
      "100": "#FFF9E6",
      "200": "#FFF0C4",
      "300": "#FFE499",
      "400": "#F5D76E",
      "500": "#D4AF37",
      "600": "#B8860B",
      "700": "#9A7209",
      "800": "#7C5A07",
      "900": "#5E4305",
      "950": "#3D2B03"
    },
    "bg": {
      "DEFAULT": "#0D0D0F",
      "secondary": "#141417",
      "tertiary": "#1A1A1F",
      "elevated": "#222228"
    },
    "fg": {
      "DEFAULT": "#FAFAF9",
      "muted": "#A1A1A1",
      "subtle": "#6B6B6B"
    },
    "success": {
      "DEFAULT": "#22C55E",
      "muted": "#22C55E20"
    },
    "warning": {
      "DEFAULT": "#EAB308",
      "muted": "#EAB30820"
    },
    "error": {
      "DEFAULT": "#EF4444",
      "muted": "#EF444420"
    },
    "line": {
      "DEFAULT": "#2A2A30",
      "hover": "#3A3A42",
      "focus": "#D4AF37"
    }
  },
  "fontFamily": {
    "display": [
      "Poppins",
      "system-ui",
      "-apple-system",
      "sans-serif"
    ],
    "sans": [
      "Inter",
      "system-ui",
      "-apple-system",
      "sans-serif"
    ],
    "mono": [
      "JetBrains Mono",
      "SF Mono",
      "monospace"
    ]
  },
  "boxShadow": {
    "glow": "0 0 40px rgba(212, 175, 55, 0.15)",
    "glow-sm": "0 0 20px rgba(212, 175, 55, 0.1)",
    "card": "0 4px 24px rgba(0, 0, 0, 0.4)",
    "elevated": "0 8px 32px rgba(0, 0, 0, 0.5)"
  },
  "animation": {
    "fade-in": "fadeIn 0.3s ease-out",
    "slide-up": "slideUp 0.4s ease-out",
    "slide-down": "slideDown 0.4s ease-out",
    "scale-in": "scaleIn 0.2s ease-out",
    "pulse-glow": "pulseGlow 2s ease-in-out infinite",
    "shimmer": "shimmer 2s linear infinite"
  },
  "keyframes": {
    "fadeIn": {
      "0%": {
        "opacity": "0"
      },
      "100%": {
        "opacity": "1"
      }
    },
    "slideUp": {
      "0%": {
        "opacity": "0",
        "transform": "translateY(10px)"
      },
      "100%": {
        "opacity": "1",
        "transform": "translateY(0)"
      }
    },
    "slideDown": {
      "0%": {
        "opacity": "0",
        "transform": "translateY(-10px)"
      },
      "100%": {
        "opacity": "1",
        "transform": "translateY(0)"
      }
    },
    "scaleIn": {
      "0%": {
        "opacity": "0",
        "transform": "scale(0.95)"
      },
      "100%": {
        "opacity": "1",
        "transform": "scale(1)"
      }
    },
    "pulseGlow": {
      "0%, 100%": {
        "boxShadow": "0 0 20px rgba(212, 175, 55, 0.1)"
      },
      "50%": {
        "boxShadow": "0 0 40px rgba(212, 175, 55, 0.25)"
      }
    },
    "shimmer": {
      "0%": {
        "backgroundPosition": "-200% 0"
      },
      "100%": {
        "backgroundPosition": "200% 0"
      }
    }
  },
  "backgroundImage": {
    "gradient-radial": "radial-gradient(var(--tw-gradient-stops))",
    "shimmer": "linear-gradient(90deg, transparent, rgba(212, 175, 55, 0.1), transparent)"
  }
}

// Tailwind's existing shades, also used by runtime SVG/status presentation.
export const palette = { blue400: '#60A5FA', orange500: '#F97316', amber400: '#FBBF24' }
