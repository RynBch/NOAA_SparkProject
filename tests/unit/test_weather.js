const test = require('node:test');
const assert = require('node:assert/strict');
const {classify,periodRow} = require('../../dashboard/weather.js');
const sample = require('../../dashboard/demo.json');

test('la chaleur seche donne un ciel bleu', () => {
  assert.equal(classify({temperature_mean:30,precipitation_total:6,precipitation_days:30}).id,'sunny');
});

test('les temperatures moderees et les periodes humides restent nuageuses', () => {
  assert.equal(classify({temperature_mean:18}).id,'cloudy');
  assert.equal(classify({temperature_mean:28,precipitation_total:60,precipitation_days:30}).id,'cloudy');
});

test('la pluie prime sur la chaleur et le froid evoque la neige', () => {
  assert.equal(classify({temperature_mean:26,precipitation_total:120,precipitation_days:30}).id,'rain');
  assert.equal(classify({temperature_mean:0,precipitation_total:120,precipitation_days:30}).id,'snow');
});

test('les fortes precipitations donnent le ciel le plus sombre', () => {
  const scene = classify({temperature_mean:18,precipitation_total:240,precipitation_days:30});
  assert.equal(scene.id,'storm');
  assert.equal(scene.precipitationRate,8);
  assert.equal(scene.label,'Pluie soutenue');
});

test('les cumuls annuels ne sont pas confondus avec une intensite quotidienne', () => {
  assert.equal(classify({temperature_mean:27,precipitation_total:300,precipitation_days:365}).id,'sunny');
});

test('les jours stations sont normalises dans la vue pays', () => {
  const scene = classify({temperature_mean:18,precipitation_total:120,precipitation_days:60,precipitation_stations:2},true);
  assert.equal(scene.precipitationRate,4);
  assert.equal(scene.id,'rain');
});

test('les valeurs absentes et non finies ne deviennent pas du beau temps', () => {
  assert.equal(classify({}).id,'neutral');
  assert.equal(classify({temperature_mean:NaN,precipitation_total:Infinity,precipitation_days:30}).id,'neutral');
  assert.equal(classify({temperature_mean:null,precipitation_total:0,precipitation_days:0}).id,'neutral');
});

test('zero degre et zero pluie restent de vraies mesures', () => {
  const scene = classify({temperature_mean:0,precipitation_total:0,precipitation_days:30});
  assert.equal(scene.temperature,0);
  assert.equal(scene.precipitationRate,0);
  assert.equal(scene.id,'snow');
});

test('la selection mensuelle ne reprend pas une moyenne annuelle en cas de trou', () => {
  const data = {yearly:[{temperature_mean:25}],monthly:[{month:1,temperature_mean:-2}]};
  assert.equal(classify(periodRow(data,1)).id,'snow');
  assert.equal(classify(periodRow(data,0)).id,'sunny');
  assert.equal(classify(periodRow(data,2)).id,'neutral');
});

test('les donnees noaa reelles permettent de verifier les changements de decor', () => {
  const months = sample.tables.station_monthly;
  const summer = months.find(r => r.station_id === 'USW00023183' && r.year === 2025 && r.month === 7);
  const winter = months.find(r => r.station_id === 'USW00094728' && r.year === 2025 && r.month === 1);
  assert.equal(classify(summer).id,'sunny');
  assert.equal(classify(winter).id,'snow');
  assert.ok(months.some(row => classify(row).id === 'rain'));
  assert.ok(months.some(row => classify(row).id === 'storm'));
});
