# Deployment Guide

## Build Status

✅ **Build Successful** - All pages generated without errors

**Generated Pages:** 10
- Homepage (/)
- About (/about)
- Cement Silos (/cement-silos)
- Concrete CloudOps (/concrete-cloudops)
- Contact (/contact)
- Cookie Policy (/cookie-policy)
- Genius Batch PRO (/genius-batch-pro)
- OMNI Mixing Technology (/omni-mixing-technology)
- Privacy Policy (/privacy-policy)
- Products (/products)

**Additional Files:**
- sitemap-index.xml (SEO)
- Optimized CSS bundles
- All assets (images, PDFs)

## Quick Deployment

### To Vercel (Recommended)

1. **Push to GitHub:**
   ```bash
   git init
   git add .
   git commit -m "Initial commit: Concrete Genius website rebuild"
   git remote add origin <your-repo-url>
   git push -u origin main
   ```

2. **Connect to Vercel:**
   - Visit https://vercel.com/new
   - Import your repository
   - Vercel auto-detects Astro configuration
   - Click "Deploy"

3. **Configure Custom Domain:**
   - In Vercel dashboard → Settings → Domains
   - Add concretegenius.com
   - Update DNS records as instructed

### To Other Hosts

**Build Output Location:** `dist/`

**Netlify:**
```bash
# Build
npx pnpm build

# Deploy
npx netlify deploy --prod --dir=dist
```

**Cloudflare Pages:**
- Connect repository
- Build command: `npx pnpm build`
- Build output: `dist`

**Any Static Host:**
Upload contents of `dist/` folder to your web server root.

## Environment Variables

None required! The site is fully static with no API keys or secrets needed.

**Optional (if you want to switch Tally forms):**
- Update the iframe `data-tally-src` URL in `src/pages/contact.astro`

## Post-Deployment Checklist

### Essential

- [ ] Verify all 10 pages load correctly
- [ ] Test contact form submission (Tally)
- [ ] Check phone number links (click-to-call)
- [ ] Verify PDF download works
- [ ] Test navigation on mobile
- [ ] Test on multiple browsers (Chrome, Firefox, Safari, Edge)
- [ ] Verify SSL certificate is active (https://)

### SEO & Analytics

- [ ] Submit sitemap to Google Search Console (https://concretegenius.com/sitemap-index.xml)
- [ ] Verify meta tags are correct (use meta tag checker)
- [ ] Check Open Graph preview (use Facebook debugger)
- [ ] Set up Google Tag Manager (if desired)
- [ ] Configure Google Analytics (if desired)

### Performance

- [ ] Run Lighthouse audit (target: 95+ on all metrics)
- [ ] Test page load speed (use PageSpeed Insights)
- [ ] Verify images load correctly
- [ ] Test mobile performance

### Accessibility

- [ ] Test keyboard navigation
- [ ] Test with screen reader (VoiceOver on Mac, NVDA on Windows)
- [ ] Verify color contrast
- [ ] Test on mobile devices

### Content Verification

- [ ] Review all technical specifications for accuracy
- [ ] Verify phone number and address are correct
- [ ] Check all internal links work
- [ ] Verify PDF opens correctly
- [ ] Test form submissions go to correct destination

## DNS Configuration

When pointing domain to your host:

**For Vercel:**
```
Type: A
Name: @
Value: 76.76.21.21

Type: CNAME
Name: www
Value: cname.vercel-dns.com
```

**For Netlify:**
```
Type: A
Name: @
Value: 75.2.60.5

Type: CNAME
Name: www
Value: <your-site>.netlify.app
```

## Maintenance

### Updating Content

1. Edit files in `src/pages/` or `src/utils/constants.ts`
2. Run `npx pnpm dev` to preview
3. Run `npx pnpm build` to build
4. Deploy (automatic if connected to Git)

### Adding New Pages

1. Create new `.astro` file in `src/pages/`
2. Use `BaseLayout` for consistent styling
3. Add link to navigation in `src/components/Header.astro`
4. Build and deploy

### Updating Images

1. Add image to `public/images/`
2. Reference as `/images/filename.jpg`
3. Build and deploy

## Troubleshooting

### Build Fails

```bash
# Clear cache and rebuild
rm -rf node_modules .astro dist
npx pnpm install
npx pnpm build
```

### Images Not Loading

- Verify images are in `public/images/` (not `src/`)
- Check file paths use `/images/` (leading slash)
- Ensure image file names match exactly (case-sensitive)

### Styles Not Applying

- Check browser console for CSS errors
- Clear browser cache
- Verify `src/styles/global.css` is imported in BaseLayout

### Form Not Working

- Verify Tally script loads (check browser console)
- Test iframe URL directly
- Ensure JavaScript is enabled

## Backup

**Critical Files to Backup:**
- `src/` - All source code
- `public/` - All assets
- `astro.config.mjs` - Configuration
- `package.json` - Dependencies
- Documentation files (README.md, site-map.md, etc.)

**Backup Strategy:**
- Git repository serves as primary backup
- Consider additional backup to cloud storage
- Export content regularly if making manual changes

## Support

For issues with the Astro framework:
- Astro Docs: https://docs.astro.build
- Astro Discord: https://astro.build/chat

For Concrete Genius specific questions:
- See README.md for project structure
- See content-sources.md for content guidelines
- See site-map.md for page structure

---

**Last Updated:** January 30, 2026

**Build Version:** 1.0.0

**Status:** ✅ Ready for Production
