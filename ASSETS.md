# Asset Inventory

## Downloaded Assets

### Images
- ✅ `public/images/logo.png` - Concrete Genius logo (1024x404px)

### Documents
- ✅ `public/pdfs/Genius-Batch-PRO-DATA-SHEET.pdf` - Genius Batch PRO brochure

## Required Images (To Be Added)

### Product Images
- `public/images/omni-mixer.jpg` - OMNI Mixer product photo
- `public/images/genius-batch-pro.jpg` - Genius Batch PRO photo
- `public/images/silo-horizontal.jpg` - Horizontal cement silo photo
- `public/images/silo-vertical.jpg` - Vertical cement silo photo

### Project/Application Photos
- `public/images/concrete-pour.jpg` - Action shot of concrete pour
- `public/images/mixer-action.jpg` - Mixer in operation
- `public/images/satisfied-operator.jpg` - Operator using equipment

### Hero/Background Images
- `public/images/hero-bg.jpg` - Homepage hero background
- `public/images/about-hero.jpg` - About page hero

## Placeholder Strategy

Until real images are provided:
- Using CSS gradient backgrounds for heroes
- Product cards use accent color backgrounds
- Alt text describes what image should show
- Image aspect ratios preserved for easy replacement

## Image Optimization Notes

When adding new images:
1. Use Astro's `<Image />` component from `astro:assets`
2. Optimize images to WebP format
3. Provide multiple sizes for responsive loading
4. Always include descriptive alt text
5. Recommended sizes:
   - Hero images: 1920x1080px
   - Product images: 800x600px
   - Thumbnails: 400x300px

## External Assets

- Favicon: Using Astro default (replace with CG branding)
- Social media icons: Using text links (no icon library to keep dependencies minimal)
