import { test } from 'node:test';
import assert from 'node:assert/strict';
import { POLICY, evaluateHold, guardrail, misconnectCost, cheapestHotel } from '../app/shared/policy.mjs';

const hotels = [
  { name: 'Grand Hyatt at SFO', available: 0, rate: 329 },
  { name: 'SFO Airport Marriott Waterfront', available: 149, rate: 229 },
  { name: 'Hilton SFO Airport Bayfront', available: 109, rate: 249 },
];

test('misconnect cost adds a hotel only for overnight waits', () => {
  assert.equal(misconnectCost(120, 229).perPax, 150 + 15 + 120);
  assert.equal(misconnectCost(600, 229).perPax, 150 + 15 * 4 + 229 + 120);
  assert.equal(misconnectCost(600, 229).overnight, true);
});

test('cheapest hotel skips sold-out properties and falls back when all are full', () => {
  assert.equal(cheapestHotel(hotels, 10).name, 'SFO Airport Marriott Waterfront');
  assert.equal(cheapestHotel(hotels, 140).name, 'SFO Airport Marriott Waterfront');
  assert.equal(cheapestHotel(hotels, 150).name, 'SFO Airport Marriott Waterfront'); // partial availability
  const none = cheapestHotel([{ name: 'X', available: 0, rate: 100 }], 5);
  assert.equal(none.soldOut, true);
  assert.equal(none.rate, POLICY.hotelFallbackRate);
});

test('holds when protecting an overnight bank is worth more than the hold', () => {
  // 12 pax need 16 min; next flight is 9.5 h later -> overnight.
  const r = evaluateHold({ banks: [{ inboundFlightId: 'RA417', pax: 12, connectionMin: 14 }], alternativeWaitMin: 570, hotels });
  assert.equal(r.decision, 'HOLD');
  assert.equal(r.holdMinutes, 16);
  assert.equal(r.paxProtected, 12);
  assert.equal(r.holdCost, 16 * 170);
  assert.equal(r.netBenefit, 12 * r.misconnectCostPerPax - 16 * 170);
  assert.equal(r.paxToReaccommodate, 0);
  assert.equal(r.hotelRoomsToBlock, 0, 'nobody left behind, so no rooms to block');
});

test('departs on time when the needed hold exceeds the cap, and rebooks everyone', () => {
  const r = evaluateHold({ banks: [{ inboundFlightId: 'RA184', pax: 38, connectionMin: -50 }], alternativeWaitMin: 570, hotels });
  assert.equal(r.decision, 'DEPART_ON_TIME');
  assert.equal(r.holdMinutes, 0);
  assert.equal(r.paxToReaccommodate, 38);
  assert.equal(r.hotelRoomsToBlock, 38);
  assert.equal(r.hotel.name, 'SFO Airport Marriott Waterfront');
});

test('short same-day wait: a small bank is not worth a long hold', () => {
  const r = evaluateHold({ banks: [{ inboundFlightId: 'RA178', pax: 5, connectionMin: 21 }], alternativeWaitMin: 189, hotels });
  // 5 * (150+15*2+120)=1500 < 9 * 170 = 1530
  assert.equal(r.decision, 'DEPART_ON_TIME');
});

test('picks the hold length that maximises net benefit across banks', () => {
  const r = evaluateHold({
    banks: [
      { inboundFlightId: 'A', pax: 10, connectionMin: 20 }, // needs 10
      { inboundFlightId: 'B', pax: 3, connectionMin: 0 }, // needs 30
      { inboundFlightId: 'C', pax: 4, connectionMin: 35 }, // escort only
    ],
    alternativeWaitMin: 600,
    hotels,
  });
  assert.equal(r.paxAssisted, 4);
  // h=10 protects 10; h=30 protects 13 but costs 20 more minutes (3400) for 3 more pax (~1677)
  assert.equal(r.holdMinutes, 10);
  assert.equal(r.paxProtected, 10);
  assert.equal(r.paxToReaccommodate, 3);
});

test('never holds a departed flight', () => {
  const r = evaluateHold({ banks: [{ inboundFlightId: 'A', pax: 40, connectionMin: 20 }], outboundStatus: 'DEPARTED', alternativeWaitMin: 600, hotels });
  assert.equal(r.decision, 'DEPART_ON_TIME');
  assert.equal(r.departed, true);
});

test('guardrail agrees, flags disagreements and policy breaches', () => {
  const base = evaluateHold({ banks: [{ inboundFlightId: 'A', pax: 12, connectionMin: 14 }], alternativeWaitMin: 570, hotels });
  assert.equal(guardrail({ decision: 'HOLD', holdMinutes: 18 }, base).verdict, 'AGREES');
  assert.equal(guardrail({ decision: 'DEPART_ON_TIME' }, base).verdict, 'REVIEW');
  const tooLong = guardrail({ decision: 'HOLD', holdMinutes: 60 }, base);
  assert.equal(tooLong.verdict, 'REVIEW');
  assert.match(tooLong.reasons.join(' '), /exceeds/);
  assert.equal(guardrail(null, base).verdict, 'PENDING');
  assert.equal(guardrail({ decision: 'MAYBE' }, base).verdict, 'REVIEW');
});
