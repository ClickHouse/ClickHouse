(function () {
  'use strict';

  // With an announcement banner configured, Next.js skips its scroll-to-top
  // on client-side navigation: the banner is position:fixed at the top of the
  // re-rendered segment, so the router considers the new page "already in
  // viewport" and leaves the scroll position where it was. (Banner-less
  // Mintlify sites scroll to top as expected; dismissing the banner makes the
  // bug disappear.) Restore the expected behavior by scrolling to the top
  // whenever a forward navigation changes the path.
  //
  // Mintlify fires `mintlify:navigate` once the new page has rendered, so the
  // scroll happens on the new page rather than on the old one mid-navigation.
  //
  // Back/forward (popstate) is deliberately left alone so the browser and
  // router can restore the previous scroll position. Cross-page hash links
  // (/page#anchor) scroll to the anchor once the new page has rendered it,
  // since the banner bug breaks that scroll too.
  var lastPath = window.location.pathname;
  var traversed = false;

  window.addEventListener('popstate', function () {
    if (window.location.pathname !== lastPath) {
      traversed = true;
    }
  });

  function findAnchor(id) {
    var exact = document.getElementById(id);
    if (exact) return exact;

    // Legacy Docusaurus anchors were lowercase, while some Mintlify anchors
    // preserve identifier casing. Accept casing-only changes in page content,
    // but fail closed if more than one element could be the intended target.
    var main = document.querySelector('main');
    if (!main) return null;

    var normalizedId = id.toLowerCase();
    var elements = main.querySelectorAll('[id]');
    var match = null;
    for (var index = 0; index < elements.length; index += 1) {
      if (elements[index].id.toLowerCase() !== normalizedId) continue;
      if (match) return null;
      match = elements[index];
    }
    return match;
  }

  // Mintlify replaces the server-rendered headings when it mounts custom
  // components. On settings pages the type and version history blocks above
  // the target can move it by several screens. Follow the replacement once,
  // provided the reader hasn't scrolled or navigated away.
  function preserveAnchor(el) {
    var top = el.getBoundingClientRect().top;
    if (top < 0 || top >= window.innerHeight) return;

    var href = window.location.href;
    var scrollY = window.scrollY;
    var observer = new MutationObserver(function () {
      if (el.isConnected) return;
      observer.disconnect();
      if (window.location.href !== href || window.scrollY !== scrollY) return;

      var replacement = document.getElementById(el.id);
      if (replacement && replacement.getBoundingClientRect().top !== top) {
        replacement.scrollIntoView();
      }
    });
    observer.observe(el.parentNode, { childList: true });
    // Pages without custom components may keep the original heading.
    window.setTimeout(function () { observer.disconnect(); }, 5000);
  }

  function scrollToAnchor(hash, source, framesLeft) {
    if (window.location.hash !== hash) return;

    var id;
    try { id = decodeURIComponent(hash.slice(1)); } catch (e) { id = hash.slice(1); }
    var el = findAnchor(id);
    if (el) {
      // The browser handles exact anchors on initial load and same-page
      // hash changes. Legacy casing variants need an explicit scroll.
      if (source === 'navigate' || el.id !== id) el.scrollIntoView();
      if (source !== 'hashchange') preserveAnchor(el);
      return;
    }

    // The new page can render a few frames after the path changes. If the
    // anchor never appears, reset the scroll only for cross-page links.
    if (framesLeft > 0) {
      window.requestAnimationFrame(function () { scrollToAnchor(hash, source, framesLeft - 1); });
    } else if (source === 'navigate') {
      window.scrollTo(0, 0);
    }
  }

  window.addEventListener('hashchange', function () {
    if (window.location.hash) {
      scrollToAnchor(window.location.hash, 'hashchange', 180);
    }
  });

  window.addEventListener('mintlify:navigate', function () {
    var path = window.location.pathname;
    if (path === lastPath) return;
    lastPath = path;
    if (traversed) {
      traversed = false;
    } else if (window.location.hash) {
      scrollToAnchor(window.location.hash, 'navigate', 180);
    } else {
      window.scrollTo(0, 0);
    }
  });

  if (window.location.hash) {
    scrollToAnchor(window.location.hash, 'initial', 180);
  }
})();
