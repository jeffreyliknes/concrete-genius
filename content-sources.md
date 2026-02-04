# Content Sources & Extraction Notes

This document tracks what content was extracted from the original Concrete Genius website and what was rewritten for clarity and improved UX.

## Source URLs

All content extracted from https://concretegenius.com/ (crawled January 2026)

### Pages Crawled

1. **Homepage:** https://concretegenius.com/
2. **OMNI Mixing Technology:** https://concretegenius.com/omni-mixing-technology
3. **Genius Batch PRO:** https://concretegenius.com/genius-batch-pro/
4. **Cement Silos:** https://concretegenius.com/cement-silos-horizontal-vertical-models/
5. **Products:** https://concretegenius.com/products-concrete-genius-mfg/
6. **Concrete CloudOps:** https://concretegenius.com/concrete-cloudops/
7. **About:** https://concretegenius.com/about/
8. **Contact:** https://concretegenius.com/contact-us
9. **Privacy Policy:** https://concretegenius.com/privacy-policy-concrete-genius-mfg/
10. **Cookie Policy:** https://concretegenius.com/Cookie-Policy

## Content Preservation Strategy

### ✅ PRESERVED EXACTLY

**Technical Specifications:**
- OMNI Mixer: 100+ yd³/hr, ≤±1% cement accuracy, 7-stage auger
- Genius Batch PRO: 200 yd³/hr, 1-2 hr setup, 600 m³ continuous pour
- Cement Silos: All model capacities (CG24H, CG27HM, CG50V, CG100V)
- 11 years zero rejected loads
- 30-year lifespan, fully modular
- 25% lighter than competitors, 10% extra capacity per load
- $60,000 savings over 5-6 years
- 10-17% CO₂ reduction vs batch mixing

**Testimonials:**
All four customer testimonials preserved verbatim:
- Aaron, CAP Construction
- Dan Veenstra, Wildman Concrete
- Dan McDonald, Smallcrete
- Marcel Wattel, North Land Concrete Pumping Ltd.

**Company Information:**
- Address: 4001 Elleffson St, Athabasca, AB T9S 1T7, Canada
- Phone: 780-675-9819
- Hours: 8am-5pm MST Mon-Fri
- Founders: John & Steve
- Tagline: "Building Better Concrete™"

**Legal Documents:**
- Privacy Policy (December 2025 version) - preserved with all legal language
- Cookie Policy (December 2025 version) - preserved with all legal language

### ✏️ REWRITTEN FOR CLARITY

**Homepage:**

*Original:* "Our mixers are designed by concrete producers for concrete producers. With a 9-year consecutive success rate in delivering high-quality pours..."

*Rewritten:* "Designed by concrete producers for concrete producers. Our technology delivers the benefits of continuous mixing without the inconsistencies of volumetric mixing."

**Reasoning:** More direct, avoids redundancy, clearer value proposition.

---

*Original:* "As producers ourselves, we know exactly what the concrete market needs the most - an accurate, durable and efficient mixer that lasts the lifetime of your operation."

*Rewritten:* "As producers ourselves, we know exactly what the concrete market needs most—an accurate, durable, and efficient mixer that lasts the lifetime of your operation."

**Reasoning:** Minor punctuation improvements for readability.

---

**OMNI Technology Page:**

*Original:* "Proprietary, feedback-controlled dosing that measures and adjusts every liter in real time —delivering consistent strength, lower waste, and fewer rejected loads."

*Kept as-is* - This was already well-written and clear.

---

*Original:* "Our mixing technology allows the ability to measure and adjust each litre of concrete while producing up to 100+yd3 per hour."

*Rewritten:* "Our mixing technology measures and adjusts every liter of concrete while producing up to 100+ yd³ per hour."

**Reasoning:** Removed redundant "allows the ability to", simplified phrasing.

---

**CloudOps Page:**

*Original page was minimal* (just a headline and login link)

*Expanded* to include:
- Feature cards for GPS tracking, remote monitoring, historical data, etc.
- Benefits for operators, owners, and quality teams
- Integration details with OMNI and Batch PRO
- Platform overview

**Reasoning:** The minimal page didn't provide enough information. Expanded based on CloudOps references throughout other pages (OMNI, Batch PRO, Privacy Policy mentions).

---

**About Page:**

*Original:* "We're Changing The Concrete Production Industry. Forever."

*Kept as-is* - Strong, confident statement appropriate for About page.

---

*Original:* "As concrete enthusiasts ourselves, we know exactly what's needed to take your projects to the next level."

*Rewritten:* "As concrete producers ourselves, we know just what producers like yourself are dealing with: rejection of loads, inconsistent slump, wasted resources, and an overbearing amount of operator responsibility."

**Reasoning:** More specific about problems being solved, more relatable to target audience.

---

**Contact Page:**

*Original included email:* sales@concretegenius.com

*Removed per client request* - All contact now goes through Tally form or phone.

**Reasoning:** Client wants all inquiries to go through the form for better tracking and management.

## Content Additions

**New Content Created:**

1. **Structured Navigation:** Organized navigation with clear hierarchy (Products → individual product pages)
2. **Product Cards:** Consistent card-based layout for product overviews
3. **Stats Sections:** Visually prominent stat displays on homepage and about page
4. **Feature Grids:** Organized feature presentations with icons
5. **CTA Sections:** Consistent call-to-action sections on all pages
6. **Comparison Table:** Cement silos comparison table for easy model selection

## Assets Downloaded

✅ **Successfully Downloaded:**
- Logo: `public/images/logo.png` (1024x404px from WP uploads)
- PDF: `public/pdfs/Genius-Batch-PRO-DATA-SHEET.pdf` (481KB)

⏳ **Placeholders Created (Need Real Images):**
- Product photos (OMNI Mixer, Batch PRO, Silos)
- Project/application photos
- Hero backgrounds (using CSS gradients as fallback)

See `ASSETS.md` for complete inventory.

## SEO Improvements

**Added:**
- Unique meta descriptions for each page (150-160 chars)
- Descriptive page titles optimized for search
- Open Graph tags for social sharing
- JSON-LD structured data (Organization schema)
- XML sitemap (auto-generated via @astrojs/sitemap)
- Canonical URLs on all pages

**Original site SEO gaps filled:**
- Many pages had generic or missing meta descriptions
- No structured data implementation
- Inconsistent title formatting
- No canonical URLs

## Accessibility Improvements

**Added:**
- Skip-to-content link on all pages
- Proper semantic HTML structure (`<nav>`, `<main>`, `<section>`)
- ARIA labels on interactive elements
- Descriptive alt text on all images
- Keyboard navigation support
- Focus states on all interactive elements
- Proper heading hierarchy (one H1 per page)

**Original site accessibility gaps:**
- Missing skip navigation
- Some missing alt text on images
- Inconsistent heading hierarchy
- Mobile menu keyboard navigation issues

## Mobile Responsiveness

**Improvements:**
- Mobile-first CSS approach
- Hamburger navigation with slide-out menu
- Touch-friendly tap targets (minimum 44x44px)
- Responsive typography (scales down on mobile)
- Responsive grids (3 columns → 2 → 1 on smaller screens)
- Horizontal scrolling tables on mobile
- Form optimized for mobile input

## Performance Optimizations

**Implemented:**
- Static site generation (no runtime JavaScript needed)
- System font stack (no external font loading)
- Minimal CSS with scoped component styles
- Lazy loading for below-fold images
- Optimized image delivery via Astro Image component
- No heavy JavaScript frameworks
- Preconnect hints for third-party resources (Tally)

**Original site issues:**
- WordPress overhead (PHP processing)
- Multiple plugin scripts
- Unoptimized images
- Render-blocking resources

## Notes & TODOs

**Verified Claims:**
- ✅ 11 years, zero rejected loads
- ✅ 100+ yd³/hr capacity
- ✅ ±1% cement accuracy
- ✅ All numerical specifications from original site

**TODO for Client:**
- [ ] Verify CG53H silo specifications (mentioned but no details found)
- [ ] Provide high-quality product photos
- [ ] Provide project/application photos for credibility
- [ ] Review all rewritten marketing copy
- [ ] Confirm all technical specifications are current
- [ ] Test Tally form integration
- [ ] Set up Google Tag Manager (if desired)
- [ ] Configure analytics

## Content Extraction Method

**Tools Used:**
- WebFetch API for page content
- Manual extraction of structured data
- Content analysis for key claims and specifications
- Asset URL identification for downloads

**Quality Assurance:**
- Cross-referenced specifications across multiple pages
- Verified testimonial attributions
- Confirmed company contact information
- Preserved legal language exactly
- Maintained brand voice while improving clarity

---

**Last Updated:** January 30, 2026

**Extracted By:** AI Agent (Claude Sonnet 4.5)

**Approved By:** [Pending client review]
