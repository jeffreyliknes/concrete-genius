#!/usr/bin/env node
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import sharp from 'sharp';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const IMAGES_DIR = path.join(__dirname, '..', 'public', 'images');
const EXTENSIONS = ['.png', '.jpg', '.jpeg'];

function getImageFiles(dir) {
  const entries = fs.readdirSync(dir, { recursive: true });
  return entries
    .filter((entry) => {
      const ext = path.extname(entry).toLowerCase();
      const fullPath = path.join(dir, entry);
      return EXTENSIONS.includes(ext) && fs.statSync(fullPath).isFile();
    })
    .map((entry) => path.join(dir, entry));
}

async function convertImage(inputPath) {
  const dir = path.dirname(inputPath);
  const base = path.basename(inputPath, path.extname(inputPath));
  const webpPath = path.join(dir, `${base}.webp`);
  const avifPath = path.join(dir, `${base}.avif`);

  const image = sharp(inputPath);

  await image.clone().webp({ quality: 80 }).toFile(webpPath);
  await image.clone().avif({ quality: 60 }).toFile(avifPath);
}

async function main() {
  console.log(`Converting images in ${IMAGES_DIR}`);
  const files = getImageFiles(IMAGES_DIR);

  if (files.length === 0) {
    console.log('No PNG or JPEG images found.');
    return;
  }

  let success = 0;
  let failed = 0;

  for (const file of files) {
    try {
      await convertImage(file);
      console.log(`  ✓ ${path.relative(IMAGES_DIR, file)} → .webp, .avif`);
      success++;
    } catch (err) {
      console.error(`  ✗ ${path.relative(IMAGES_DIR, file)}: ${err.message}`);
      failed++;
    }
  }

  console.log(`\nDone: ${success} converted, ${failed} failed.`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
