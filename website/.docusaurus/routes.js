import React from 'react';
import ComponentCreator from '@docusaurus/ComponentCreator';

export default [
  {
    path: '/relational/__docusaurus/debug',
    component: ComponentCreator('/relational/__docusaurus/debug', 'c48'),
    exact: true
  },
  {
    path: '/relational/__docusaurus/debug/config',
    component: ComponentCreator('/relational/__docusaurus/debug/config', '386'),
    exact: true
  },
  {
    path: '/relational/__docusaurus/debug/content',
    component: ComponentCreator('/relational/__docusaurus/debug/content', '701'),
    exact: true
  },
  {
    path: '/relational/__docusaurus/debug/globalData',
    component: ComponentCreator('/relational/__docusaurus/debug/globalData', '894'),
    exact: true
  },
  {
    path: '/relational/__docusaurus/debug/metadata',
    component: ComponentCreator('/relational/__docusaurus/debug/metadata', '6d1'),
    exact: true
  },
  {
    path: '/relational/__docusaurus/debug/registry',
    component: ComponentCreator('/relational/__docusaurus/debug/registry', '4e2'),
    exact: true
  },
  {
    path: '/relational/__docusaurus/debug/routes',
    component: ComponentCreator('/relational/__docusaurus/debug/routes', '13f'),
    exact: true
  },
  {
    path: '/relational/docs',
    component: ComponentCreator('/relational/docs', '569'),
    routes: [
      {
        path: '/relational/docs',
        component: ComponentCreator('/relational/docs', 'ce8'),
        routes: [
          {
            path: '/relational/docs',
            component: ComponentCreator('/relational/docs', '92a'),
            routes: [
              {
                path: '/relational/docs/Constraints',
                component: ComponentCreator('/relational/docs/Constraints', '161'),
                exact: true,
                sidebar: "tutorialSidebar"
              },
              {
                path: '/relational/docs/DataTypes',
                component: ComponentCreator('/relational/docs/DataTypes', '892'),
                exact: true,
                sidebar: "tutorialSidebar"
              },
              {
                path: '/relational/docs/getting-started',
                component: ComponentCreator('/relational/docs/getting-started', '584'),
                exact: true,
                sidebar: "tutorialSidebar"
              },
              {
                path: '/relational/docs/Indexes',
                component: ComponentCreator('/relational/docs/Indexes', 'd65'),
                exact: true,
                sidebar: "tutorialSidebar"
              },
              {
                path: '/relational/docs/Statistics',
                component: ComponentCreator('/relational/docs/Statistics', '0c6'),
                exact: true,
                sidebar: "tutorialSidebar"
              }
            ]
          }
        ]
      }
    ]
  },
  {
    path: '/relational/',
    component: ComponentCreator('/relational/', '09d'),
    exact: true
  },
  {
    path: '*',
    component: ComponentCreator('*'),
  },
];
