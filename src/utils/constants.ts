// Company Information
export const COMPANY = {
  name: 'Concrete Genius',
  tagline: 'Building Better Concrete™',
  phone: '780-675-9819',
  phoneHref: 'tel:1-780-675-9819',
  address: {
    street: '4001 Elleffson St',
    city: 'Athabasca',
    province: 'AB',
    postalCode: 'T9S 1T7',
    country: 'Canada',
    full: '4001 Elleffson St, Athabasca, AB T9S 1T7, Canada',
    mapUrl: 'https://maps.app.goo.gl/KRW4qtLcgPUXZEJt8',
  },
  hours: '8am-5pm MST Mon-Fri',
  social: {
    facebook: 'https://www.facebook.com/Concrete-Genius-Mfg-101271102624052',
    youtube: 'https://www.youtube.com/channel/UC_cVyvQmTvCtugyEvZfGRkg',
  },
};

// Navigation Links
export const NAV_LINKS = [
  { href: '/products', label: 'Products' },
  { href: '/omni-mixing-technology', label: 'OMNI Technology' },
  { href: '/about', label: 'About' },
  { href: '/contact', label: 'Contact' },
];

// Key Statistics
export const STATS = {
  yearsNoRejectedLoads: 11,
  maxCapacityYards: 100,
  maxCapacityMetric: 75,
  cementAccuracy: '±1%',
  co2Reduction: '10-17%',
  lifespanYears: 30,
  lighterThanCompetitors: '25%',
  extraCapacityPerLoad: '10%',
  savingsOverYears: '$60,000',
  savingsTimeframe: '5-6 years',
};

// Products
export const PRODUCTS = {
  omni: {
    name: 'OMNI Mixer',
    slug: 'omni-mixing-technology',
    shortDescription: 'Next-gen volumetric mixer with precise dosing, 7-stage auger, and full telematics via Concrete CloudOps™.',
    capacity: 'Up to 60 m³/hr (unlock 100 m³/hr)',
  },
  batchPro: {
    name: 'Genius Batch PRO',
    slug: 'genius-batch-pro',
    shortDescription: 'Mobile wet batch plant: 200 yd³/hr with 1–2 hr setup, integrated CloudOps™ for dispatching and GPS tracking.',
    capacity: 'High capacity • Rapid setup',
    pdfUrl: '/pdfs/Genius-Batch-PRO-DATA-SHEET.pdf',
  },
  silos: {
    name: 'Cement Silos',
    slug: 'cement-silos',
    shortDescription: 'Horizontal and vertical silos from 24.5 m³ to 99 m³ with integrated conveyors and dust collection.',
    models: 'CG24H • CG27HM • CG53H • CG50V • CG100V',
  },
  cloudOps: {
    name: 'Concrete CloudOps™',
    slug: 'concrete-cloudops',
    shortDescription: 'Real-time monitoring and control platform for your Concrete Genius mixers.',
    loginUrl: 'https://app.concretecloudops.io/',
  },
};

// Testimonials
export const TESTIMONIALS = [
  {
    quote: 'We did a 220 cubic meter pour, came in at about 220.5 or 222.5 so in my world thats a good day, we hit our numbers. Without interruption! We started at about 9:30am and finished at about 2:30pm so we hit the mark with our finisher so they\'re happy. All in all the project as far as I\'m concerned is a success. Muchly Appreciated. I\'ll always call Concrete Genius for sure!',
    author: 'Aaron',
    company: 'CAP Construction',
  },
  {
    quote: 'When I\'m pouring with Concrete Genius I worry about one thing, my job and that\'s it. Today I put my phone in my lunch kit and just focused on the pouring going on inside the building. No texting the batch plant or waiting on hold while a crew and pump operator look at me waiting to get moving again, no measuring up, no stressing about where the next load is, no hot spots or noticing how many trucks are stacking up on site. No cold joints or dropping my placing guys to help finish wild setting old concrete. No plugging every 10 mins or having the hopper run dry because of all the lumps and precast on the grate. Just pour as fast as I can go. I couldn\'t be happier, playing in the mud with half the stress I usually have.',
    author: 'Dan Veenstra',
    company: 'Wildman Concrete',
  },
  {
    quote: 'We\'ve poured everything from a 40 slump on the inside of a living room floor last week to typically outside on a hot day, we\'ll pour something like a 100 slump. But, finishers love it (Omni-Mixing Technology) because you can adjust the slump: in one wheelbarrow load if it\'s a little bit wet or a little bit dry for their preference it\'s no problem. It\'s carefully calculated, so they\'re pretty happy with that. So, whatever they like to work with. The finishers are a picky bunch, so they\'ve been happy with the adaptability of it, for sure. I expect to continue building this relationship, for sure. We get a good rate and one of the things that we love is as a smaller company that does some smaller work and some patch jobs is there\'s no delivery fee... So, anything above a load, 50 or 75 square feet, we\'re saving a ton of money.',
    author: 'Dan McDonald',
    company: 'Smallcrete',
  },
  {
    quote: 'It\'s a good product, you can adjust it any way you want it... if you want it stiffer you can back off the water, it\'s good. Always enjoy working with these trucks!',
    author: 'Marcel Wattel',
    company: 'North Land Concrete Pumping Ltd.',
  },
];
