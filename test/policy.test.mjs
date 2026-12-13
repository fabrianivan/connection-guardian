import { test } from 'node:test';
import assert from 'node:assert/strict';
import { POLICY, evaluateHold, guardrail, misconnectCost, cheapestHotel, holdCost, withOverrides, cleanOverrides, passengerOutcome } from '../app/shared/policy.mjs';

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
  const noSprint = withOverrides({ sprintMinutes: 0 });
  const r = evaluateHold({ banks: [{ inboundFlightId: 'RA178', pax: 5, connectionMin: 21 }], alternativeWaitMin: 189, hotels }, noSprint);
  // 5 * (150+15*2+120)=1500 < 9 * 170 = 1530
  assert.equal(r.decision, 'DEPART_ON_TIME');
});

test('partial hold: a short hold plus a fast-track sprint beats a full hold', () => {
  const r = evaluateHold({ banks: [{ inboundFlightId: 'RA178', pax: 5, connectionMin: 21 }], alternativeWaitMin: 189, hotels });
  // needs 9 min; 1 min + 8 min sprint, half of 5 pax (floor 2) make it: 2*300 - 170 = 430
  assert.equal(r.decision, 'HOLD');
  assert.equal(r.holdMinutes, 1);
  assert.equal(r.partialHold, true);
  assert.equal(r.paxProtected, 2);
  assert.equal(r.paxToReaccommodate, 3);
});

test('knock-on: holds past the turnaround buffer and crew slack cost more', () => {
  assert.deepEqual(holdCost(15), { total: 2550, direct: 2550, knockOn: 0, crew: 0 });
  assert.deepEqual(holdCost(30), { total: 5100 + 900, direct: 5100, knockOn: 900, crew: 0 });
  assert.equal(holdCost(45).crew, 2500);
  assert.equal(holdCost(30, { turnBufferMin: 0 }).knockOn, 2700);
  // A tight turnaround makes the same hold not worth it.
  const banks = [{ inboundFlightId: 'A', pax: 20, connectionMin: 5 }];
  const loose = evaluateHold({ banks, alternativeWaitMin: 240, hotels }, withOverrides({ sprintMinutes: 0 }));
  const tight = evaluateHold({ banks, alternativeWaitMin: 240, hotels, turnBufferMin: 0, crewSlackMin: 10 }, withOverrides({ sprintMinutes: 0 }));
  assert.equal(loose.decision, 'HOLD');
  assert.equal(tight.decision, 'DEPART_ON_TIME');
});

test('no sprint without a hold: departing on time protects no one beyond the escort', () => {
  // needs 6 min: a 0-min "partial hold" would count 2 of 4 as protected; it must not.
  const r = evaluateHold({ banks: [{ inboundFlightId: 'A', pax: 4, connectionMin: 24 }], alternativeWaitMin: 60, hotels }, withOverrides({ holdCostPerMinute: 400 }));
  assert.equal(r.decision, 'DEPART_ON_TIME');
  assert.equal(r.options[0].paxProtected, 0);
  assert.equal(r.paxToReaccommodate, 4);
});

test('passenger outcome follows the hold, including the fast-track sprint', () => {
  const hold = { decision: 'HOLD', hold_minutes: 10 };
  assert.equal(passengerOutcome(-3, hold), 'PROTECTED_WITH_ASSIST');
  assert.equal(passengerOutcome(5, null), 'PENDING');
  assert.equal(passengerOutcome(10, hold), 'PROTECTED_BY_HOLD');
  assert.equal(passengerOutcome(18, hold), 'FAST_TRACK');
  assert.equal(passengerOutcome(19, hold), 'REACCOMMODATE');
  assert.equal(passengerOutcome(5, { decision: 'DEPART_ON_TIME', hold_minutes: 0 }), 'REACCOMMODATE');
  assert.equal(passengerOutcome(18, { decision: 'HOLD', holdMinutes: 10 }, withOverrides({ sprintMinutes: 0 })), 'REACCOMMODATE');
});

test('what-if: the overnight cap moves with the hold cap, rates stay at most 1', () => {
  const p = withOverrides({ maxHoldMinutes: 60, sprintSuccessRate: 5 });
  assert.equal(p.maxHoldOvernightMinutes, 75);
  assert.equal(p.sprintSuccessRate, 1);
  assert.deepEqual(cleanOverrides({ holdCostPerMinute: 170, bogus: 3, churnCost: null }), {});
  assert.deepEqual(cleanOverrides({ maxHoldMinutes: 20, maxHoldOvernightMinutes: 50 }), { maxHoldMinutes: 20, maxHoldOvernightMinutes: 50 });
});

test('withOverrides keeps known numeric keys only', () => {
  const p = withOverrides({ holdCostPerMinute: '250', bogus: 1, churnCost: -5, maxHoldMinutes: 'x' });
  assert.equal(p.holdCostPerMinute, 250);
  assert.equal(p.churnCost, POLICY.churnCost);
  assert.equal(p.maxHoldMinutes, POLICY.maxHoldMinutes);
  assert.equal('bogus' in p, false);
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
