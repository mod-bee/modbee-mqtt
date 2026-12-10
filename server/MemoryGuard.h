// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

// =============================================================================
// THE MEMORY GUARD'S DECISIONS (broker.memory-limit-percent)
// =============================================================================
//
// What `serve` decides from each sample of the memory, every 200 ms: the
// server's own memory as a percent of what it may use, and its container's as
// a percent of the container's limit. Kept apart from the loop that measures,
// so it can be tested without a process at its limit.
//
//   TAKES HOLD   past `percent` for `sustainSamples` samples in a row - a
//                moment's spike is not an overload - or at once with the
//                container ten points further past (the kernel's limit near).
//   LETS GO      ten points under for as many samples; or
//   LETS GO, HELD NOT GROWING: after `steadySamples` with the memory no higher
//                (a point's give), the server's own memory within what it may
//                use (100 %) and its container under the guard. What holds it
//                is kept on purpose - retained messages, connected sessions -
//                and does not drain; a guard that waited for it held for ever
//                and locked the server out. Never past its budget, nor with
//                its container at the guard: a gateway's broker let go at
//                161 % of its budget and grew on until its container was at
//                its limit. It takes hold again `regrow` points past where it
//                let go (past 100 % at the latest), or with its container at
//                the guard; back under the guard, that is over.

#ifndef MODBEE_MEMORY_GUARD_H
#define MODBEE_MEMORY_GUARD_H

#include <algorithm>

struct MemoryGuardSettings {
    unsigned long long percent = 85;      // 0: off
    long long sustainSamples = 5;         // samples past (or under) before it acts
    long long steadySamples = 300;        // held this long, not growing, it lets go; 0: never
    unsigned long long regrow = 5;        // points past where it let go before it takes hold again
};

class MemoryGuard {
public:
    enum class Act { None, TakeHold, LetGo, LetGoSteady };

    explicit MemoryGuard(const MemoryGuardSettings& s) : _s(s), _armedAt(s.percent) {}

    // One sample: the server's own percent, its container's (0: none). What to do now.
    Act sample(unsigned long long own, unsigned long long box) {
        if (_s.percent == 0) return Act::None;
        const unsigned long long worst = std::max(own, box);
        const bool kernelNear = box >= _s.percent + 10;
        if (worst + 10 < _s.percent) _armedAt = _s.percent;     // a release for held memory is over
        if (!_holding) {
            _under = 0;
            _over = past(own, box) ? _over + 1 : 0;
            if (_over >= _s.sustainSamples || kernelNear) {
                _holding = true;
                _over = 0;
                _steady = 0;
                _level = worst;
                return Act::TakeHold;
            }
            return Act::None;
        }
        _over = 0;
        _under = worst + 10 < _s.percent ? _under + 1 : 0;
        if (worst > _level + 1) {
            _level = worst;
            _steady = 0;
        } else {
            _steady++;
        }
        if (_under >= _s.sustainSamples) {
            _holding = false;
            _armedAt = _s.percent;
            return Act::LetGo;
        }
        // Held, not growing - but within its budget and its container under
        // the guard, or it is not let go however long it has been steady.
        if (_s.steadySamples > 0 && _steady >= _s.steadySamples && own <= 100 && box < _s.percent) {
            _holding = false;
            _armedAt = std::min<unsigned long long>(std::max(own, _s.percent) + _s.regrow, 101);
            return Act::LetGoSteady;
        }
        return Act::None;
    }

    bool holding() const { return _holding; }
    // Where its own memory takes hold now: the guard, or above it after
    // letting go of held memory (past 100 % at the latest). Its container's
    // takes hold at the guard whichever.
    unsigned long long armedAt() const { return _armedAt; }
    // Not holding, and this would be the first sample past: the moment to give
    // back what the allocator holds free and measure again.
    bool firstPast(unsigned long long own, unsigned long long box) const {
        return !_holding && _over == 0 && past(own, box);
    }

private:
    MemoryGuardSettings _s;
    bool _holding = false;
    long long _over = 0, _under = 0, _steady = 0;
    unsigned long long _level = 0, _armedAt = 0;
    bool past(unsigned long long own, unsigned long long box) const { return own >= _armedAt || box >= _s.percent; }
};

#endif
