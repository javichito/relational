/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  tutorialSidebar: [
    {
      type: 'doc',
      id: 'getting-started',
      label: '🚀 Getting Started',
    },
    {
      type: 'category',
      label: 'Core Features',
      collapsed: false,
      items: [
        'DataTypes',
        'Constraints',
        'Indexes',
        'Statistics',
      ],
    },
  ],
};

module.exports = sidebars;
