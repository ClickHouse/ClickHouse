// Image carousel with basePath support.
// Usage: <Carousel label="Gallery" slides={[{ src: "/images/foo.webp", alt: "…", title: "…", description: "…" }]} />
// Flip through slides with the arrow buttons, the dots, the left and right arrow keys, or a swipe.
export const Carousel = ({ slides = [], label = "Image carousel" }) => {
  const [index, setIndex] = useState(0);
  const [touchStart, setTouchStart] = useState(null);
  const count = slides.length;
  if (count === 0) return null;

  const base = (typeof window !== 'undefined' && window.location.pathname.startsWith('/docs')) ? '/docs' : '';
  const resolve = (src) => (src && src.startsWith('/') ? base + src : src);
  const go = (next) => setIndex(((next % count) + count) % count);
  const current = slides[index];

  const onKeyDown = (event) => {
    if (event.key === 'ArrowLeft') { event.preventDefault(); go(index - 1); }
    if (event.key === 'ArrowRight') { event.preventDefault(); go(index + 1); }
  };
  const onTouchEnd = (event) => {
    if (touchStart === null) return;
    const dx = event.changedTouches[0].clientX - touchStart;
    if (Math.abs(dx) > 40) go(dx < 0 ? index + 1 : index - 1);
    setTouchStart(null);
  };

  return (
    <div
      className="ch-carousel"
      role="region"
      aria-roledescription="carousel"
      aria-label={label}
      tabIndex={0}
      onKeyDown={onKeyDown}
    >
      <div
        className="ch-carousel-viewport"
        onTouchStart={(event) => setTouchStart(event.touches[0].clientX)}
        onTouchEnd={onTouchEnd}
      >
        {slides.map((slide, i) => (
          <div
            key={slide.src}
            className="ch-carousel-slide"
            role="group"
            aria-roledescription="slide"
            aria-label={`${i + 1} of ${count}`}
            aria-hidden={i !== index}
            style={{ display: i === index ? 'block' : 'none' }}
          >
            <img src={resolve(slide.src)} alt={slide.alt || slide.title || ''} />
          </div>
        ))}
        {count > 1 && (
          <>
            <button type="button" className="ch-carousel-nav ch-carousel-prev" aria-label="Previous slide" onClick={() => go(index - 1)}>
              <svg viewBox="0 0 24 24" width="22" height="22" aria-hidden="true"><path d="M15 5l-7 7 7 7" fill="none" stroke="currentColor" strokeWidth="2.25" strokeLinecap="round" strokeLinejoin="round" /></svg>
            </button>
            <button type="button" className="ch-carousel-nav ch-carousel-next" aria-label="Next slide" onClick={() => go(index + 1)}>
              <svg viewBox="0 0 24 24" width="22" height="22" aria-hidden="true"><path d="M9 5l7 7-7 7" fill="none" stroke="currentColor" strokeWidth="2.25" strokeLinecap="round" strokeLinejoin="round" /></svg>
            </button>
            <div className="ch-carousel-controls">
              <div className="ch-carousel-dots">
                {slides.map((slide, i) => (
                  <button
                    key={slide.src}
                    type="button"
                    className={i === index ? 'ch-carousel-dot ch-carousel-dot-active' : 'ch-carousel-dot'}
                    aria-label={`Show slide ${i + 1}: ${slide.title || slide.alt || ''}`}
                    aria-current={i === index}
                    onClick={() => go(i)}
                  />
                ))}
              </div>
              <span className="ch-carousel-count">{index + 1} / {count}</span>
            </div>
          </>
        )}
      </div>
      <div className="ch-carousel-footer">
        <p className="ch-carousel-caption" aria-live="polite">
          {current.title && <strong>{current.title}</strong>}
          {current.title && current.description ? ' ' : ''}
          {current.description}
        </p>
      </div>
    </div>
  );
};
