export namespace sharedTheme {
    namespace colors {
        let athena: {
            "50": string;
            "100": string;
            "200": string;
            "300": string;
            "400": string;
            "500": string;
            "600": string;
            "700": string;
            "800": string;
            "900": string;
            "950": string;
        };
        namespace bg {
            let DEFAULT: string;
            let secondary: string;
            let tertiary: string;
            let elevated: string;
        }
        namespace fg {
            let DEFAULT_1: string;
            export { DEFAULT_1 as DEFAULT };
            export let muted: string;
            export let subtle: string;
        }
        namespace success {
            let DEFAULT_2: string;
            export { DEFAULT_2 as DEFAULT };
            let muted_1: string;
            export { muted_1 as muted };
        }
        namespace warning {
            let DEFAULT_3: string;
            export { DEFAULT_3 as DEFAULT };
            let muted_2: string;
            export { muted_2 as muted };
        }
        namespace error {
            let DEFAULT_4: string;
            export { DEFAULT_4 as DEFAULT };
            let muted_3: string;
            export { muted_3 as muted };
        }
        namespace line {
            let DEFAULT_5: string;
            export { DEFAULT_5 as DEFAULT };
            export let hover: string;
            export let focus: string;
        }
    }
    namespace fontFamily {
        let display: string[];
        let sans: string[];
        let mono: string[];
    }
    let boxShadow: {
        glow: string;
        "glow-sm": string;
        card: string;
        elevated: string;
    };
    let animation: {
        "fade-in": string;
        "slide-up": string;
        "slide-down": string;
        "scale-in": string;
        "pulse-glow": string;
        shimmer: string;
    };
    namespace keyframes {
        let fadeIn: {
            "0%": {
                opacity: string;
            };
            "100%": {
                opacity: string;
            };
        };
        let slideUp: {
            "0%": {
                opacity: string;
                transform: string;
            };
            "100%": {
                opacity: string;
                transform: string;
            };
        };
        let slideDown: {
            "0%": {
                opacity: string;
                transform: string;
            };
            "100%": {
                opacity: string;
                transform: string;
            };
        };
        let scaleIn: {
            "0%": {
                opacity: string;
                transform: string;
            };
            "100%": {
                opacity: string;
                transform: string;
            };
        };
        let pulseGlow: {
            "0%, 100%": {
                boxShadow: string;
            };
            "50%": {
                boxShadow: string;
            };
        };
        let shimmer: {
            "0%": {
                backgroundPosition: string;
            };
            "100%": {
                backgroundPosition: string;
            };
        };
    }
    let backgroundImage: {
        "gradient-radial": string;
        shimmer: string;
    };
}
export namespace palette {
    let blue400: string;
    let orange500: string;
    let amber400: string;
}
