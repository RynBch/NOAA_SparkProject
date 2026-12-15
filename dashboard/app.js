const $ = id => document.getElementById(id);
const fmt = (n, digits = 1) => n == null ? 'Manquant' : Number(n).toLocaleString('fr-FR', {maximumFractionDigits: digits});
const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const monthNames = ['Jan', 'Fév', 'Mar', 'Avr', 'Mai', 'Juin', 'Juil', 'Août', 'Sep', 'Oct', 'Nov', 'Déc'];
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
  let svg = '';
  for (let i = 0; i <= 4; i++) {
    const value = low + (high - low) * i / 4;
    svg += `<line class="grid" x1="${left}" x2="${w-right}" y1="${y(value)}" y2="${y(value)}"/><text x="${left-9}" y="${y(value)+3}" text-anchor="end">${esc(fmt(value))}</text>`;
  }
  // une valeur absente interrompt la courbe au lieu detre remplacee par zero
  let segment = [];
  const flush = () => { if (segment.length) svg += `<path class="curve" d="${segment.join(' ')}"/>`; segment = []; };
  rows.forEach((row, i) => {
    const value = row[field];
    svg += `<text x="${x(i)}" y="${h-10}" text-anchor="middle">${esc(labels[i])}</text>`;
    if (value == null) { flush(); svg += `<text x="${x(i)}" y="${h-bottom-7}" text-anchor="middle">×</text>`; return; }
    const title = esc(labels[i] + ' : ' + fmt(value));
    if (bars) {
      const width = Math.min(42, (w-left-right) / rows.length * .65);
      svg += `<rect x="${x(i)-width/2}" y="${y(value)}" width="${width}" height="${Math.max(1,y(0)-y(value))}" rx="3" fill="${row.precipitation_coverage < .95 ? '#a9bdc3' : '#327e90'}"><title>${title}</title></rect>`;
    } else {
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
  const annual = data.yearly[0] || {}, regional = data.station === 'all';
  $('temperature').textContent = annual.temperature_mean == null ? 'Manquant' : fmt(annual.temperature_mean) + ' °C';
  $('rain').textContent = annual.precipitation_total == null ? 'Manquant' : fmt(annual.precipitation_total) + ' mm';
  $('rain-label').textContent = regional ? 'Pluie moyenne par station' : 'Précipitations observées';
  $('monthly-rain-title').textContent = regional ? 'Pluie mensuelle moyenne par station' : 'Précipitations mensuelles';
  $('coverage').textContent = coverageText(annual.temperature_coverage);
  $('coverage-note').textContent = fmt(annual.temperature_days, 0) + ' / ' + fmt(annual.expected_days, 0) + (regional ? ' jours-stations' : ' jours');
  $('rain-note').textContent = (annual.precipitation_coverage < 1 ? 'Cumul partiel · ' : 'Couverture · ') + coverageText(annual.precipitation_coverage);
  $('stations').textContent = fmt(regional ? annual.station_count : 1, 0);
  $('period').textContent = 'Année ' + data.year;
  $('scope').textContent = data.country + ' · ' + (regional ? 'Vue pays, stations à poids égal' : $('station').selectedOptions[0].textContent) + ' · ' + data.year;
  const monthly = Array.from({length:12}, (_, i) => data.monthly.find(r => r.month === i+1) || {month:i+1, temperature_mean:null, precipitation_total:null});
  chart('temperature-chart', monthly, 'temperature_mean', monthNames);
  chart('rain-chart', monthly, 'precipitation_total', monthNames, true);
  const seasons = ['DJF','MAM','JJA','SON'].map(s => data.seasonal.find(r => r.season === s) || {season:s, precipitation_total:null});
  chart('season-chart', seasons, 'precipitation_total', seasons.map(s => s.season), true);
  const titles = {hottest_day:'Jour le plus chaud', coldest_day:'Jour le plus froid', wettest_day:'Jour le plus pluvieux'};
  $('record-cards').innerHTML = Object.entries(titles).map(([type,title]) => {
    const row = data.records.find(r => r.record === type);
    return `<article class="record"><h3>${title}</h3><strong class="value">${row ? esc(fmt(row.value)) + (row.unit === 'C' ? ' °C' : ' mm') : 'Manquant'}</strong><p>${row ? esc(new Date(row.date+'T12:00:00Z').toLocaleDateString('fr-FR',{timeZone:'UTC'})) : 'Aucune mesure disponible'}</p><p class="station">${row ? esc(row.station_name) + '<br>' + esc(row.station_id) : ''}</p></article>`;
  }).join('');
  $('coverage-table').innerHTML = '<table><thead><tr><th>Mois</th><th>Température</th><th>Pluie</th><th>Pluie observée</th></tr></thead><tbody>' + monthly.map((r,i) => `<tr><td>${monthNames[i]}</td><td><span class="coverage-track"><i style="width:${100*(r.temperature_coverage || 0)}%"></i></span>${esc(coverageText(r.temperature_coverage))}</td><td class="${r.precipitation_coverage < .95 ? 'low' : ''}">${esc(coverageText(r.precipitation_coverage))}</td><td>${esc(fmt(r.precipitation_total))}</td></tr>`).join('') + '</tbody></table>';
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
    if (request === seriesRequest) { error(e.message); current = null; $('content').hidden = true; }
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
let searchTimer;
$('search').addEventListener('input', () => { clearTimeout(searchTimer); searchTimer = setTimeout(() => { page = 1; loadStations().then(loadSeries).catch(e => error(e.message)); }, 350); });
for (const [id,delta] of [['previous',-1],['next',1]]) $(id).addEventListener('click', () => { page += delta; loadStations().then(loadSeries).catch(e => error(e.message)); });
$('export').addEventListener('click', () => {
  if (!current) return;
  // cet export ne recalcule aucun indicateur et conserve les champs manquants vides
  const fields = ['month','temperature_mean','temperature_min','temperature_max','precipitation_total','temperature_days','precipitation_days','expected_days','temperature_coverage','precipitation_coverage'];
  const csv = [fields.join(';'), ...current.monthly.map(r => fields.map(f => r[f] ?? '').join(';'))].join('\r\n');
  const url = URL.createObjectURL(new Blob(['\ufeff'+csv],{type:'text/csv;charset=utf-8'}));
  const link = document.createElement('a'); link.href = url; link.download = 'noaa-'+current.year+'-'+current.station+'.csv'; link.click(); URL.revokeObjectURL(url);
});

(async () => {
  try {
    const catalog = await api('/api/catalog'); countries = catalog.countries;
    if (!countries.length) throw new Error('Aucun pays disponible. Lancez le calcul des analyses.');
    options($('country'), countries, c => c.country, c => c.country);
    // la premiere vue choisit le pays avec le plus de stations dans le catalogue spark
    const initial = countries.reduce((best, country) => country.station_count > best.station_count ? country : best);
    $('country').value = initial.country;
    $('mode').textContent = catalog.manifest.dataset_kind === 'demo' ? 'Démonstration · ' + catalog.manifest.station_count + ' stations' : 'Données du projet';
    await changeCountry();
  } catch (e) { error(e.message); $('content').hidden = true; }
})();
