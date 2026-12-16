const $ = id => document.getElementById(id);
const fmt = (n, digits = 1) => n == null ? 'Manquant' : Number(n).toLocaleString('fr-FR', {maximumFractionDigits: digits});
const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const monthNames = ['Jan', 'Fév', 'Mar', 'Avr', 'Mai', 'Juin', 'Juil', 'Août', 'Sep', 'Oct', 'Nov', 'Déc'];
const monthLabels = ['Janvier','Février','Mars','Avril','Mai','Juin','Juillet','Août','Septembre','Octobre','Novembre','Décembre'];
const sky = new NoaaWeather.Sky($('weather-particles'), $('motion-toggle'));
const displayCountry = country => country === 'United States' ? 'États-Unis' : country;
let countries = [], current = null, page = 1, total = 0, seriesRequest = 0, catalogRequest = 0;

async function api(path, params = {}) {
  const response = await fetch(path + '?' + new URLSearchParams(params), {cache:'no-store'});
  const payload = await response.json();
  if (!response.ok) throw new Error(payload.error || 'Lecture des résultats impossible.');
  return payload;
}

function error(message = '') {
  $('error').hidden = !message;
  $('error').textContent = message;
}

function options(element, rows, value, label) {
  element.replaceChildren(...rows.map(row => new Option(label(row), value(row))));
}

function chart(id, rows, field, labels, bars = false) {
  const numbers = rows.map(r => r[field]).filter(n => n != null && Number.isFinite(n));
  if (!numbers.length) { $(id).innerHTML = '<div class="empty">Aucune mesure disponible sur cette période.</div>'; return; }
  const w = 540, h = 240, left = 47, right = 18, top = 20, bottom = 35;
  let low = bars ? 0 : Math.floor(Math.min(...numbers) - 2), high = Math.ceil(Math.max(...numbers) + (bars ? 1 : 2));
  if (high <= low) high = low + 1;
  const x = i => left + (i + .5) * (w - left - right) / rows.length;
  const y = n => top + (high - n) * (h - top - bottom) / (high - low);
  let svg = `<defs><linearGradient id="${id}-bar" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="white" stop-opacity=".72"/><stop offset="1" stop-color="white" stop-opacity=".24"/></linearGradient><linearGradient id="${id}-area" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="white" stop-opacity=".2"/><stop offset="1" stop-color="white" stop-opacity="0"/></linearGradient></defs>`;
  for (let i = 0; i <= 4; i++) {
    const value = low + (high - low) * i / 4;
    svg += `<line class="grid" x1="${left}" x2="${w-right}" y1="${y(value)}" y2="${y(value)}"/><text x="${left-9}" y="${y(value)+3}" text-anchor="end">${esc(fmt(value))}</text>`;
  }
  // une valeur absente interrompt la courbe au lieu detre remplacee par zero
  let segment = [], first = 0, last = 0;
  const flush = () => {
    if (segment.length) {
      svg += `<path fill="url(#${id}-area)" d="${segment.join(' ')} L${last},${h-bottom} L${first},${h-bottom} Z"/>`;
      svg += `<path class="curve" d="${segment.join(' ')}"/>`;
    }
    segment = [];
  };
  rows.forEach((row, i) => {
    const value = row[field];
    const focused = rows.length === 12 && row.month === Number($('focus-month').value);
    if (focused) svg += `<rect class="focus-column" x="${x(i)-16}" y="${top}" width="32" height="${h-top-bottom}" rx="9"/>`;
    svg += `<text x="${x(i)}" y="${h-10}" text-anchor="middle">${esc(labels[i])}</text>`;
    if (value == null) { flush(); svg += `<text x="${x(i)}" y="${h-bottom-7}" text-anchor="middle">×</text>`; return; }
    const title = esc(labels[i] + ' : ' + fmt(value));
    if (bars) {
      const width = Math.min(42, (w-left-right) / rows.length * .65);
      svg += `<rect x="${x(i)-width/2}" y="${y(value)}" width="${width}" height="${Math.max(1,y(0)-y(value))}" rx="4" fill="url(#${id}-bar)" opacity="${row.precipitation_coverage < .95 ? '.45' : '1'}" ${focused ? 'stroke="white" stroke-width="1"' : ''}><title>${title}</title></rect>`;
    } else {
      if (!segment.length) first = x(i);
      last = x(i);
      segment.push((segment.length ? 'L' : 'M') + x(i) + ',' + y(value));
      svg += `<circle class="dot" cx="${x(i)}" cy="${y(value)}" r="4"><title>${title}</title></circle>`;
    }
  });
  flush();
  $(id).innerHTML = `<svg viewBox="0 0 ${w} ${h}" role="img" aria-label="${esc($(id).parentElement.querySelector('h3').textContent)}">${svg}</svg>`;
}

function coverageText(value) {
  return value == null ? '-' : fmt(100 * value, 0) + ' %';
}

function render(data) {
  current = data;
  const month = Number($('focus-month').value), regional = data.station === 'all';
  const selected = NoaaWeather.periodRow(data, month);
  const scene = NoaaWeather.classify(selected, regional);
  sky.set(scene.id);
  $('scene-label').textContent = scene.label;
  $('scene-symbol').innerHTML = NoaaWeather.symbol(scene.id);
  $('temperature').innerHTML = selected.temperature_mean == null ? '<span class="unit">Manquant</span>' : esc(fmt(selected.temperature_mean)) + '<span class="unit">°C</span>';
  $('temperature').setAttribute('aria-label', 'Température moyenne estimée : ' + fmt(selected.temperature_mean) + (selected.temperature_mean == null ? '' : ' degrés Celsius'));
  $('hero-range').textContent = selected.temperature_min == null && selected.temperature_max == null ? '' : 'Extrêmes : ' + fmt(selected.temperature_min) + '° / ' + fmt(selected.temperature_max) + '°';
  $('rain').textContent = selected.precipitation_total == null ? 'Manquant' : fmt(selected.precipitation_total) + ' mm';
  $('rain-label').textContent = regional ? 'Pluie moyenne par station' : 'Précipitations observées';
  $('monthly-rain-title').textContent = regional ? 'Pluie mensuelle moyenne par station' : 'Précipitations mensuelles';
  $('coverage').textContent = coverageText(selected.temperature_coverage);
  $('coverage-meter').style.width = 100 * (selected.temperature_coverage || 0) + '%';
  $('coverage-note').textContent = fmt(selected.temperature_days, 0) + ' / ' + fmt(selected.expected_days, 0) + (regional ? ' jours-stations' : ' jours');
  $('rain-note').textContent = (selected.precipitation_coverage < 1 ? 'Cumul partiel · ' : 'Couverture · ') + coverageText(selected.precipitation_coverage);
  $('stations').textContent = fmt(regional ? selected.station_count : 1, 0);
  const period = month ? monthLabels[month-1] + ' ' + data.year : 'Année ' + data.year;
  $('period').textContent = period;
  $('selection-caption').textContent = period;
  const station = data.monthly[0] || {};
  $('location-title').textContent = regional ? displayCountry(data.country) : station.station_name || data.station;
  $('scope').textContent = (regional ? 'Stations à poids égal' : displayCountry(data.country) + ' · ' + data.station) + ' · ' + period;
  $('record-year').textContent = data.year;
  $('season-year').textContent = data.year;
  const monthly = Array.from({length:12}, (_, i) => data.monthly.find(r => r.month === i+1) || {month:i+1, temperature_mean:null, precipitation_total:null});
  chart('temperature-chart', monthly, 'temperature_mean', monthNames);
  chart('rain-chart', monthly, 'precipitation_total', monthNames, true);
  const seasons = ['DJF','MAM','JJA','SON'].map(s => data.seasonal.find(r => r.season === s) || {season:s, precipitation_total:null});
  chart('season-chart', seasons, 'precipitation_total', seasons.map(s => s.season), true);
  const titles = {hottest_day:'Jour le plus chaud', coldest_day:'Jour le plus froid', wettest_day:'Jour le plus pluvieux'};
  const recordIcons = {hottest_day:'<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M2 12h2M20 12h2M5 5l2 2M17 17l2 2M5 19l2-2M17 7l2-2"/>',coldest_day:'<path d="M12 2v20M3 7l18 10M3 17L21 7M8 4l4 4 4-4M8 20l4-4 4 4"/>',wettest_day:'<path d="M12 3s-6 7-6 11a6 6 0 0012 0c0-4-6-11-6-11z"/>'};
  $('record-cards').innerHTML = Object.entries(titles).map(([type,title]) => {
    const row = data.records.find(r => r.record === type);
    return `<article class="record glass"><div class="record-label"><svg viewBox="0 0 24 24" aria-hidden="true">${recordIcons[type]}</svg><h3>${title}</h3></div><strong class="value">${row ? esc(fmt(row.value)) + (row.unit === 'C' ? ' °C' : ' mm') : 'Manquant'}</strong><p>${row ? esc(new Date(row.date+'T12:00:00Z').toLocaleDateString('fr-FR',{timeZone:'UTC'})) : 'Aucune mesure disponible'}</p><p class="station">${row ? esc(row.station_name) + '<br><span class="station-id">' + esc(row.station_id) + '</span>' : ''}</p></article>`;
  }).join('');
  $('coverage-table').innerHTML = '<table><thead><tr><th>Mois</th><th>Température</th><th>Pluie</th><th>Pluie (mm)</th></tr></thead><tbody>' + monthly.map((r,i) => `<tr class="${month === i+1 ? 'selected' : ''}"><td>${monthNames[i]}</td><td><span class="coverage-track"><i style="width:${100*(r.temperature_coverage || 0)}%"></i></span>${esc(coverageText(r.temperature_coverage))}</td><td class="${r.precipitation_coverage < .95 ? 'low' : ''}">${esc(coverageText(r.precipitation_coverage))}</td><td>${esc(fmt(r.precipitation_total))}</td></tr>`).join('') + '</tbody></table>';
  $('season-table').innerHTML = '<table><thead><tr><th>Saison</th><th>Pluie (mm)</th><th>Couverture pluie</th></tr></thead><tbody>' + seasons.map(r => `<tr><td>${esc(r.season)}</td><td>${esc(fmt(r.precipitation_total))}</td><td>${esc(coverageText(r.precipitation_coverage))}</td></tr>`).join('') + '</tbody></table>';
  $('provenance').textContent = `${data.manifest.selected_rows.toLocaleString('fr-FR')} observations quotidiennes analysées par Spark, de ${data.manifest.start_year} à ${data.manifest.end_year}. ` + (data.manifest.dataset_kind === 'demo' ? 'Échantillon officiel de développement, distinct du volume complet du projet.' : 'Résultats issus du jeu préparé du projet.');
  $('updated').textContent = 'Calcul Spark : ' + new Date(data.manifest.generated_at).toLocaleDateString('fr-FR');
  $('export').disabled = false;
}

async function loadSeries() {
  const request = ++seriesRequest;
  error(); $('content').setAttribute('aria-busy','true'); $('export').disabled = true;
  try {
    const result = await api('/api/series', {country:$('country').value,station:$('station').value,year:$('year').value});
    if (request === seriesRequest) render(result);
  } catch (e) {
    if (request === seriesRequest) { error(e.message); current = null; $('content').hidden = true; sky.set('neutral'); }
  } finally {
    if (request === seriesRequest) { $('content').setAttribute('aria-busy','false'); if (current) $('content').hidden = false; }
  }
}

async function loadStations() {
  const request = ++catalogRequest;
  const result = await api('/api/catalog', {country:$('country').value,q:$('search').value,page});
  if (request !== catalogRequest) return;
  total = result.total_stations;
  options($('station'), [{station_id:'all',station_name:'Toutes les stations du pays'}, ...result.stations], r => r.station_id, r => r.station_id === 'all' ? r.station_name : r.station_name + ' · ' + r.station_id);
  $('station-count').textContent = total + ' station' + (total > 1 ? 's' : '') + ' · page ' + page;
  $('previous').disabled = page === 1; $('next').disabled = page * 100 >= total;
}

async function changeCountry() {
  page = 1; $('search').value = '';
  const country = countries.find(c => c.country === $('country').value);
  options($('year'), [...country.years].sort((a,b) => b-a), y => y, y => y);
  await loadStations(); await loadSeries();
}

$('filters').addEventListener('submit', event => { event.preventDefault(); loadSeries(); });
$('country').addEventListener('change', () => changeCountry().catch(e => error(e.message)));
$('station').addEventListener('change', loadSeries);
$('year').addEventListener('change', loadSeries);
$('focus-month').addEventListener('change', () => { if (current) render(current); });
let searchTimer;
$('search').addEventListener('input', () => { clearTimeout(searchTimer); searchTimer = setTimeout(() => { page = 1; loadStations().then(loadSeries).catch(e => error(e.message)); }, 350); });
for (const [id,delta] of [['previous',-1],['next',1]]) $(id).addEventListener('click', () => { page += delta; loadStations().then(loadSeries).catch(e => error(e.message)); });
$('export').addEventListener('click', () => {
  if (!current) return;
  // cet export ne recalcule aucun indicateur et conserve les champs manquants vides
  const fields = ['month','temperature_mean','temperature_min','temperature_max','precipitation_total','temperature_days','precipitation_days','expected_days','temperature_coverage','precipitation_coverage'];
  const month = Number($('focus-month').value);
  const rows = month ? current.monthly.filter(row => row.month === month) : current.monthly;
  const csv = [fields.join(';'), ...rows.map(r => fields.map(f => r[f] ?? '').join(';'))].join('\r\n');
  const url = URL.createObjectURL(new Blob(['\ufeff'+csv],{type:'text/csv;charset=utf-8'}));
  const link = document.createElement('a'); link.href = url; link.download = 'noaa-'+current.year+'-'+current.station+(month ? '-'+month : '')+'.csv'; link.click(); URL.revokeObjectURL(url);
});

// les liens gardent aussi un etat actif lors de la navigation dans les analyses
document.querySelectorAll('.section-nav a').forEach(link => link.addEventListener('click', () => {
  document.querySelectorAll('.section-nav a').forEach(item => item.classList.toggle('active', item === link));
}));

(async () => {
  try {
    const catalog = await api('/api/catalog'); countries = catalog.countries;
    if (!countries.length) throw new Error('Aucun pays disponible. Lancez le calcul des analyses.');
    options($('country'), countries, c => c.country, c => displayCountry(c.country));
    // la premiere vue choisit le pays avec le plus de stations dans le catalogue spark
    const initial = countries.reduce((best, country) => country.station_count > best.station_count ? country : best);
    $('country').value = initial.country;
    $('mode').textContent = catalog.manifest.dataset_kind === 'demo' ? 'Démonstration · ' + catalog.manifest.station_count + ' stations' : 'Données du projet';
    await changeCountry();
  } catch (e) { error(e.message); $('content').hidden = true; }
})();
