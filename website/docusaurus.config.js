// @ts-check

/** @type {import('@docusaurus/types').Config} */
const config = {
  title: 'Relational',
  tagline: 'A modern in-memory relational database implemented in Javascript',
  favicon: 'img/favicon.ico',

  // Set the production url of your site here
  url: 'https://javichito.github.io',
  // Set the /<projectName>/ pathname under which your site is served
  // For GitHub pages deployment, it is often '/<projectName>/'
  baseUrl: '/relational/',

  // GitHub pages deployment config.
  organizationName: 'javichito',
  projectName: 'relational',

  onBrokenLinks: 'throw',
  onBrokenMarkdownLinks: 'warn',

  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  presets: [
    [
      'classic',
      /** @type {import('@docusaurus/preset-classic').Options} */
      ({
        docs: {
          sidebarPath: './sidebars.js',
          // Important: Point to the root docs folder
          path: '../docs',
          routeBasePath: 'docs',
          editUrl: 'https://github.com/javichito/relational/tree/main/',
        },
        blog: false, // Disable blog for now
        theme: {
          customCss: './src/css/custom.css',
        },
      }),
    ],
  ],

  themeConfig:
    /** @type {import('@docusaurus/preset-classic').ThemeConfig} */
    ({
      // Premium aesthetics: Dark mode by default
      colorMode: {
        defaultMode: 'dark',
        disableSwitch: false,
        respectPrefersColorScheme: true,
      },
      navbar: {
        title: 'Relational',
        logo: {
          alt: 'Relational Logo',
          src: 'img/logo.svg',
        },
        items: [
          {
            type: 'docSidebar',
            sidebarId: 'tutorialSidebar',
            position: 'left',
            label: 'Documentation',
          },
          {
            href: 'https://github.com/javichito/relational',
            label: 'GitHub',
            position: 'right',
          },
        ],
      },
      footer: {
        style: 'dark',
        links: [
          {
            title: 'Docs',
            items: [
              {
                label: 'Getting Started',
                to: '/docs/getting-started',
              },
              {
                label: 'Data Types',
                to: '/docs/DataTypes',
              },
            ],
          },
          {
            title: 'Community',
            items: [
              {
                label: 'GitHub',
                href: 'https://github.com/javichito/relational',
              },
            ],
          },
        ],
        copyright: `Copyright © ${new Date().getFullYear()} Relational. Built with Docusaurus.`,
      },
      prism: {
        theme: require('prism-react-renderer').themes.github,
        darkTheme: require('prism-react-renderer').themes.dracula,
      },
    }),
};

module.exports = config;
