# pulsar-elixir logo

**Outflow** shows a message inside a drop. The open curve traces its path into a stream.

## Choose a file

Use the [horizontal logo](svg/horizontal.svg) at 160 px wide or more. For avatars and
narrow spaces, use the [symbol](svg/symbol.svg). At 16–32 px, use the favicon with its
slightly larger dot.

| Background | Symbol | Horizontal |
| --- | --- | --- |
| Light | [SVG](svg/symbol.svg) · [PNG](png/symbol.png) | [SVG](svg/horizontal.svg) · [PNG](png/horizontal.png) |
| Dark | [SVG](svg/symbol-dark.svg) · [PNG](png/symbol-dark.png) | [SVG](svg/horizontal-dark.svg) · [PNG](png/horizontal-dark.png) |
| Light, one color | [Black SVG](svg/symbol-black.svg) · [PNG](png/symbol-black.png) | [Black SVG](svg/horizontal-black.svg) · [PNG](png/horizontal-black.png) |
| Dark, one color | [White SVG](svg/symbol-white.svg) · [PNG](png/symbol-white.png) | [White SVG](svg/horizontal-white.svg) · [PNG](png/horizontal-white.png) |

The SVGs contain editable paths, including the lettering. No font installation is required.
The transparent PNGs are 1024 × 1024 px for the symbol and 2136 × 384 px for the horizontal logo.

Leave at least one dot diameter of clear space around the artwork outside browser tabs.
Keep the proportions and the open space around the dot. Use the mark to identify
`pulsar-elixir` and avoid implying endorsement by Apache Pulsar or Elixir.

## Colors

| Element | On white | On deep violet (`#19142A`) |
| --- | --- | --- |
| Drop and hyphen | `#6532B5` | `#B99AFF` |
| Message | `#087FDC` | `#59C5FF` |
| Lettering | `#221A35` | `#FFFFFF` |

## Browser tabs

The [SVG favicon](favicon/favicon.svg) switches to the dark-background palette when the
browser requests dark mode. Its default purple (`#8254D5`) also works on dark tabs.
The [ICO](favicon/favicon.ico) contains the same sizes as the individual PNGs
([16](favicon/favicon-16.png), [32](favicon/favicon-32.png) and [48](favicon/favicon-48.png) px).

If you serve both files from the site root, add these lines to the page head.

```html
<link rel="icon" href="/favicon.ico" sizes="16x16 32x32 48x48">
<link rel="icon" href="/favicon.svg" type="image/svg+xml" sizes="any">
```
