export const GlobalSearch = ({ placeholder = 'Search ClickHouse docs...' }) => {
  // Mintlify evaluates imported components as self-contained functions, so
  // helpers used by the component must stay within the component scope.
  // The legacy *.mintlify.app source exposed pages at the host root, while
  // the *.mintlify.site source includes a /docs prefix.
  const previewUrlPattern = /^https?:\/\/private-7c7dfe99\.mintlify\.(?:app|site)\/(?:docs(?:\/|(?=[?#]|$)))?/;
  const transformSource = (source) => {
    let url = source.url || '';
    const isPreview = previewUrlPattern.test(url);
    if (isPreview) {
      url = url.replace(
        previewUrlPattern,
        'https://clickhouse.com/docs/'
      );
    }
    const tabs = [];
    if (isPreview || /clickhouse\.com\/docs(\/|$)/.test(url)) {
      tabs.push('Docs');
    } else if (url.indexOf('github.com') !== -1 && /\/issues(\/|$)/.test(url)) tabs.push('Docs');
    else if (/\/blog(\/|$)/.test(url)) tabs.push('Docs');
    else if (url.indexOf('clickhouse.com') !== -1) tabs.push('Docs');
    return Object.assign({}, source, { tabs, url });
  };

  const ref = useRef(null);
  useEffect(() => {
    const el = ref.current;
    if (!el || el.dataset.inkeepMounted === '1') return;
    // Use a unique id for every mount. Mintlify remounts this subtree when the
    // theme changes, and the previous target can linger briefly in the DOM.
    window.__globalSearchSeq = (window.__globalSearchSeq || 0) + 1;
    const targetId = 'inkeep-global-search-' + window.__globalSearchSeq;
    el.id = targetId;

    // These are public client-side Inkeep keys.
    const keyStaging = 'd3e2792740610240ff7bcf2c2a78a33012812eb4f3e34d54';
    const keyLocal = 'b25e5cf856ec9da60d250578b59dace8417359feeedcbc6b';
    const apiKey = /\.mintlify\.(?:app|site)$/.test(window.location.hostname) ? keyStaging : keyLocal;
    // Pinned with its subresource integrity hash.
    const embedUrl = 'https://cdn.jsdelivr.net/npm/@inkeep/cxkit-js@0.5.119/dist/embed.js';
    const embedIntegrity = 'sha384-+Gf6Mr27hHCxYbuIDvsYAH5kgS5v8WYmSCrsokwyFn0SDpTn0sdeq88sHj3nphi0';
    const config = {
      baseSettings: {
        apiKey,
        organizationDisplayName: 'ClickHouse',
        primaryBrandColor: '#fdff75',
        transformSource,
        colorMode: {
          sync: {
            target: document.documentElement,
            attributes: ['class'],
            isDarkMode: (attributes) =>
              ((attributes && attributes.class) || '').indexOf('dark') !== -1,
          },
        },
        theme: {
          styles: [
            {
              key: 'hide-single-tab',
              type: 'style',
              value: '.ikp-ai-search-results__tab-list { display: none !important; }',
            },
            {
              key: 'section-search-box',
              type: 'style',
              value: [
                '.ikp-ai-search-input-group {',
                '  border-radius: 6px;',
                '  background: var(--background-light, #ffffff);',
                '  box-shadow: 0 0 0 1px rgb(156 163 175 / 0.3);',
                '  padding-top: 0;',
                '  padding-bottom: 0;',
                '  min-height: 2.25rem;',
                '}',
                '.ikp-ai-search-input { min-height: 0; }',
                '.ikp-ai-search-results__list { margin-top: 0.5rem !important; }',
                '.ikp-ai-search-input-group:hover {',
                '  box-shadow: 0 0 0 1px rgb(75 85 99 / 0.3);',
                '}',
                '.dark .ikp-ai-search-input-group {',
                '  background: var(--background-dark, #151515);',
                '  box-shadow: 0 0 0 1px rgb(75 85 99 / 0.3);',
                '  filter: brightness(1.1);',
                '}',
                '.dark .ikp-ai-search-input-group:hover {',
                '  box-shadow: 0 0 0 1px rgb(107 114 128 / 0.3);',
                '  filter: brightness(1.25);',
                '}',
              ].join('\n'),
            },
          ],
        },
      },
      searchSettings: {
        defaultQuery: new URLSearchParams(window.location.search).get('term') || '',
        placeholder,
        debounceTimeMs: 300,
        maxResults: 20,
        shouldShowContentSnippets: true,
        contentSnippetLength: 200,
        shouldHighlightMatches: true,
        tabs: ['Docs'],
      },
    };

    let widget;
    const mount = () => {
      widget = window.Inkeep.EmbeddedSearch('#' + targetId, config);
      el.dataset.inkeepMounted = '1';
    };

    let script = document.getElementById('inkeep-embed-js-script');
    if (!script) {
      script = document.createElement('script');
      script.id = 'inkeep-embed-js-script';
      script.type = 'module';
      script.src = embedUrl;
      script.integrity = embedIntegrity;
      script.crossOrigin = 'anonymous';
      document.head.appendChild(script);
    }
    if (window.Inkeep?.EmbeddedSearch) mount();
    else script.addEventListener('load', mount, { once: true });

    return () => {
      script.removeEventListener('load', mount);
      try {
        if (widget && typeof widget.unmount === 'function') widget.unmount();
        else if (widget && typeof widget.destroy === 'function') widget.destroy();
      } catch (error) {
        // Ignore cleanup errors from an already-detached widget.
      }
      if (el) el.dataset.inkeepMounted = '';
    };
  }, [placeholder]);

  return <div ref={ref} className="not-prose" style={{ margin: '1.25rem 0' }} />;
};
