'use strict';

// Stand-in for html-minifier-terser, which has open advisories and no patched
// release. @docusaurus/bundler and html-webpack-plugin both require it by name,
// so package.json "overrides" points that name here. Only minify() is provided.
// Remove this directory and the override once Docusaurus no longer depends on
// html-minifier-terser.
//
// The caller's html-minifier-terser options are ignored on purpose: one
// conservative option set keeps comments, attributes and attribute order, which
// React hydration depends on.

const swc = require('@swc/html');

const options = {
  removeComments: false,
  preserveComments: [],
  tagOmission: 'keep-head-and-body',
  sortSpaceSeparatedAttributeValues: false,
  sortAttributes: false,
  normalizeAttributes: false,
  removeEmptyAttributes: false,
  removeRedundantAttributes: 'none',
  minifyJs: true,
  minifyJson: true,
  minifyCss: true,
};

exports.minify = async (html) => {
  const result = await swc.minify(Buffer.from(html), options);
  return result.code;
};
