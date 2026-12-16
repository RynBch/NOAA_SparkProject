/* le decor interprete des moyennes sans annoncer une observation meteo instantanee */
(function (root) {
  'use strict';

  function finite(value) {
    return typeof value === 'number' && Number.isFinite(value) ? value : null;
  }

  function periodRow(data, month) {
    // un mois absent ne doit jamais reutiliser silencieusement la moyenne annuelle
    return month ? data.monthly.find(row => row.month === month) || {} : data.yearly[0] || {};
  }

  function classify(row = {}, regional = false) {
    const temperature = finite(row.temperature_mean);
    const precipitation = finite(row.precipitation_total);
    const days = finite(row.precipitation_days);
    // en vue pays le cumul est moyen mais les jours sont additionnes entre stations
    const contributors = regional ? finite(row.precipitation_stations) : 1;
    const rate = precipitation != null && precipitation >= 0 && days > 0 && contributors > 0
      ? precipitation / (days / contributors) : null;
    let id = 'neutral', label = 'Ambiance indéterminée';
    if (temperature != null && temperature <= 2) { id = 'snow'; label = 'Froid hivernal'; }
    else if (rate != null && rate >= 6) { id = 'storm'; label = 'Pluie soutenue'; }
    else if (rate != null && rate >= 3) { id = 'rain'; label = 'Ambiance pluvieuse'; }
    else if (temperature != null && temperature >= 24 && (rate == null || rate < 1.5)) { id = 'sunny'; label = 'Chaleur & ciel bleu'; }
    else if (temperature != null) { id = 'cloudy'; label = 'Ambiance nuageuse'; }
    return {id, label, temperature, precipitationRate: rate};
  }

  function symbol(id) {
    const sun = '<circle cx="24" cy="24" r="7"/><path d="M24 7v4M24 37v4M7 24h4M37 24h4M12 12l3 3M33 33l3 3M12 36l3-3M33 15l3-3"/>';
    const cloud = '<path d="M13 31a7 7 0 010-14 10 10 0 0119-2 8 8 0 013 16H13z"/>';
    const icons = {sunny:sun, cloudy:cloud, neutral:cloud,
      rain:cloud+'<path d="M16 36l-2 4M25 36l-2 4M34 36l-2 4"/>',
      storm:cloud+'<path d="M25 32l-5 7h5l-3 6M13 36l-2 4M36 36l-2 4"/>',
      snow:cloud+'<path d="M16 36v8M12 40h8M13 37l6 6M13 43l6-6M32 36v8M28 40h8M29 37l6 6M29 43l6-6"/>'};
    return '<svg viewBox="0 0 48 48">'+(icons[id] || cloud)+'</svg>';
  }

  class Sky {
    constructor(canvas, toggle) {
      this.canvas = canvas;
      this.context = canvas.getContext('2d');
      this.toggle = toggle;
      this.scene = 'neutral';
      this.paused = false;
      this.frame = null;
      this.last = 0;
      this.reduced = window.matchMedia('(prefers-reduced-motion: reduce)');
      this.particles = Array.from({length:110}, () => ({x:Math.random(),y:Math.random(),size:Math.random(),phase:Math.random()*Math.PI*2}));
      window.addEventListener('resize', () => { this.resize(); this.draw(0); });
      document.addEventListener('visibilitychange', () => this.schedule());
      this.reduced.addEventListener('change', () => this.schedule());
      toggle.addEventListener('click', () => { this.paused = !this.paused; this.schedule(); });
      this.resize(); this.schedule();
    }

    resize() {
      this.width = window.innerWidth; this.height = window.innerHeight;
      const ratio = Math.min(window.devicePixelRatio || 1, 1.5);
      this.canvas.width = Math.round(this.width * ratio); this.canvas.height = Math.round(this.height * ratio);
      this.context?.setTransform(ratio,0,0,ratio,0,0);
    }

    set(scene) {
      this.scene = scene;
      document.body.dataset.weather = scene;
      this.schedule();
    }

    schedule() {
      cancelAnimationFrame(this.frame); this.frame = null; this.last = 0;
      const paused = this.paused || this.reduced.matches;
      document.body.classList.toggle('motion-paused', paused);
      this.toggle.setAttribute('aria-pressed', String(paused));
      this.toggle.disabled = this.reduced.matches;
      const label = this.reduced.matches ? 'Animations désactivées selon vos préférences système' : paused ? 'Activer les animations' : 'Mettre les animations en pause';
      this.toggle.setAttribute('aria-label', label); this.toggle.title = label;
      this.toggle.innerHTML = paused ? '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M8 5l11 7-11 7z"/></svg>' : '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M9 6v12M15 6v12"/></svg>';
      // le ciel reste affiche meme si canvas nest pas disponible
      this.draw(0);
      if (!paused && !document.hidden && this.context && ['rain','storm','snow'].includes(this.scene)) this.frame = requestAnimationFrame(time => this.tick(time));
    }

    tick(time) {
      if (!this.last) this.last = time;
      const delta = Math.min((time-this.last)/1000,.06);
      // trente images par seconde suffisent au decor et limitent son cout
      if (delta >= 1/30) { this.draw(delta); this.last = time; }
      this.frame = requestAnimationFrame(next => this.tick(next));
    }

    draw(delta) {
      const context = this.context;
      if (!context) return;
      context.clearRect(0,0,this.width,this.height);
      const snow = this.scene === 'snow';
      if (!snow && !['rain','storm'].includes(this.scene)) return;
      const count = snow ? 75 : this.scene === 'storm' ? 110 : 75;
      context.lineCap = 'round';
      for (let i=0;i<count;i++) {
        const p = this.particles[i];
        p.y = (p.y + delta*(snow ? .025+p.size*.035 : .5+p.size*.6))%1;
        p.phase += delta*.5;
        p.x = (p.x + delta*(snow ? Math.sin(p.phase)*.008 : -.08) + 1)%1;
        const x=p.x*this.width,y=p.y*this.height;
        context.beginPath();
        if (snow) {
          context.fillStyle = `rgba(247,253,255,${.35+p.size*.4})`;
          context.arc(x,y,1+p.size*2.7,0,Math.PI*2); context.fill();
        } else {
          context.strokeStyle = `rgba(215,237,255,${.15+p.size*.22})`;
          context.lineWidth = .5+p.size*.6;
          context.moveTo(x,y); context.lineTo(x-3-p.size*3,y+12+p.size*16); context.stroke();
        }
      }
    }
  }

  const api = {classify,symbol,periodRow,Sky};
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  else root.NoaaWeather = api;
})(typeof globalThis !== 'undefined' ? globalThis : this);
