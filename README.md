# Concrete Genius Website

Modern, high-performance website for Concrete Genius Manufacturing, built with Astro for optimal performance, portability, and ease of maintenance.

## 🚀 Quick Start

### Prerequisites
- Node.js 18+ 
- pnpm (used via npx if not installed globally)

### Development

```bash
# Install dependencies
npx pnpm install

# Start dev server (http://localhost:4321)
npx pnpm dev

# Build for production
npx pnpm build

# Preview production build
npx pnpm preview
```

## 📁 Project Structure

```
/
├── public/
│   ├── images/          # Static images (logo, etc.)
│   ├── pdfs/            # Downloadable documents
│   ├── favicon.svg
│   └── favicon.ico
├── src/
│   ├── components/
│   │   ├── Button.astro
│   │   ├── Card.astro
│   │   ├── Footer.astro
│   │   ├── Header.astro
│   │   ├── Hero.astro
│   │   ├── SpecTable.astro
│   │   └── Testimonial.astro
│   ├── layouts/
│   │   └── BaseLayout.astro
│   ├── pages/
│   │   ├── index.astro              # Homepage
│   │   ├── about.astro
│   │   ├── cement-silos.astro
│   │   ├── concrete-cloudops.astro
│   │   ├── contact.astro
│   │   ├── cookie-policy.astro
│   │   ├── genius-batch-pro.astro
│   │   ├── omni-mixing-technology.astro
│   │   ├── privacy-policy.astro
│   │   └── products.astro
│   ├── styles/
│   │   ├── global.css               # Design system & global styles
│   │   └── reset.css                # CSS reset
│   └── utils/
│       └── constants.ts             # Company info, products, testimonials
├── astro.config.mjs
├── package.json
├── tsconfig.json
├── ASSETS.md                        # Asset inventory
├── site-map.md                      # Site structure documentation
└── README.md
```

## 🎨 Design System

### CSS Custom Properties

The site uses CSS custom properties (variables) for consistent styling:

- **Colors:** Primary blue (#1a4d7a), accent orange (#f39c12), neutral grays
- **Typography:** System font stack, responsive font sizes
- **Spacing:** 8px base unit scale
- **Container:** Max-width 1200px
- **Breakpoints:** 640px, 768px, 1024px, 1280px

All design tokens are defined in `src/styles/global.css`.

### Components

Reusable Astro components in `src/components/`:
- **Button:** Primary and secondary button styles
- **Card:** Container with hover effects
- **Hero:** Page header with gradient background
- **SpecTable:** Technical specifications display
- **Testimonial:** Customer testimonial card

## 📝 Content Updates

### Company Information

Edit `src/utils/constants.ts` to update:
- Phone number, address, hours
- Product descriptions and capacities
- Statistics and key claims
- Testimonials
- Social media links

### Contact Form

The contact form uses Tally. To change the form:
1. Update the iframe `data-tally-src` URL in `src/pages/contact.astro`
2. The Tally script will auto-load the form

### Images

**Adding Images:**
- Place images in `public/images/`
- Reference as `/images/filename.jpg` in pages
- Astro automatically optimizes images when using the `<Image />` component

**Downloaded Assets:**
- Logo: `public/images/logo.png`
- PDF: `public/pdfs/Genius-Batch-PRO-DATA-SHEET.pdf`

See `ASSETS.md` for complete asset inventory.

## 🌐 Deployment

### Vercel (Recommended)

1. Push repository to GitHub
2. Connect to Vercel
3. Vercel auto-detects Astro and deploys
4. Set custom domain in Vercel settings

### Other Hosts

The site generates static HTML and works on any static host:
- **Netlify:** Drop the `dist/` folder
- **Cloudflare Pages:** Connect repository
- **AWS S3 + CloudFront:** Upload `dist/` folder
- **Any static file server:** Serve the `dist/` folder

**Build command:** `npx pnpm build`  
**Output directory:** `dist/`

## 🔍 SEO Features

- ✅ Unique page titles and meta descriptions
- ✅ Open Graph tags for social sharing
- ✅ Canonical URLs
- ✅ XML sitemap (auto-generated)
- ✅ Structured data (JSON-LD) for Organization
- ✅ Semantic HTML with proper heading hierarchy

## ♿ Accessibility

- Semantic HTML elements (`<nav>`, `<main>`, `<article>`)
- Skip-to-content link
- ARIA labels on interactive elements
- Keyboard navigation support
- Focus states on all interactive elements
- Descriptive alt text on images
- Color contrast meets WCAG AA standards

## 🚀 Performance

- Static site generation (no client-side JavaScript needed)
- Optimized images with lazy loading
- System fonts (no external font loading)
- Minimal CSS, scoped styles
- Fast page loads (target: 95+ Lighthouse score)

## 📄 Key Technical Details Preserved

### OMNI Mixer
- Up to 100 yd³/hr capacity
- ≤±1% cement accuracy by mass
- 7-stage mixing auger
- Proprietary feedback-controlled dosing
- CloudOps™ telemetry integration

### Genius Batch PRO
- 200 yd³/hr capacity
- 1-2 hour setup time
- Zero rejected loads (11 years)
- 600 m³ continuous pour capability
- 20% less waste

### Company Claims
- 11 years, zero rejected loads
- 30-year lifespan, fully modular
- 25% lighter than competitors
- $60,000 savings over 5-6 years
- 10-17% CO₂ reduction vs batch mixing

## 🛠️ Tech Stack

- **Framework:** Astro 5.x
- **Styling:** Plain CSS with custom properties
- **Icons:** Inline SVG (no icon library)
- **Forms:** Tally embedded forms
- **Analytics:** Ready for Google Tag Manager (not included)
- **Sitemap:** @astrojs/sitemap

## 📚 Documentation

- `site-map.md` - Complete site structure and content mapping
- `ASSETS.md` - Asset inventory and image requirements
- `README.md` - This file

## 🤝 Support

**Company Contact:**
- Phone: 780-675-9819
- Location: Athabasca, Alberta, Canada
- Hours: 8am-5pm MST Mon-Fri

## 📝 License

Copyright © 2026 Concrete Genius Mfg. All rights reserved.

---

Built with ❤️ and Astro
