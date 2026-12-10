// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#pragma once

// A bounded queue between exactly one producer thread and one consumer
// thread, with no lock.
//
// The shards of a multi-core broker talk only through these: one ring for
// every ordered pair of shards, so each ring has one writer and one reader by
// construction and needs nothing heavier than two atomic indices.
//
// BOUNDED, AND IT SAYS WHEN IT IS FULL. push() returns false rather than
// growing or waiting; the caller decides what a full ring means - which for a
// message is "that shard could not take it", reported, and never "it was
// delivered".
//
// AND IT HOLDS ONLY WHAT IS IN IT. The slots live in fixed blocks, linked,
// taken as the ring fills and given back as it drains (one kept spare, so a
// ring going round does not allocate). The bound is the capacity asked for;
// the memory is what is queued. A ring built whole cost a four-shard server
// some 56 MB before the first message, and stayed that big for good.

#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <new>

template <typename T>
class SpscRing {
public:
    // Slots in one block: what an idle ring costs, and how often a busy one
    // moves to the next block.
    static constexpr size_t kBlock = 256;

    explicit SpscRing(size_t capacity) {
        size_t size = 2;
        while (size < capacity) size *= 2;
        _capacity = size;
        _blockSlots = size < kBlock ? size : kBlock;
        _headBlock = _tailBlock = new Block(_blockSlots);
        if (_headBlock->slots == nullptr) std::abort();   // as a vector that could not be built
    }

    ~SpscRing() {
        Block* block = _headBlock;
        while (block != nullptr) {
            Block* next = block->next.load(std::memory_order_relaxed);
            delete block;
            block = next;
        }
        delete _spare.load(std::memory_order_relaxed);
    }

    SpscRing(const SpscRing&) = delete;
    SpscRing& operator=(const SpscRing&) = delete;

    // Producer side. False when the ring holds its capacity - or, never
    // expected, when there is no memory for the next block.
    bool push(const T& value) {
        const size_t tail = _tail.load(std::memory_order_relaxed);
        const size_t head = _head.load(std::memory_order_acquire);
        if (tail - head >= _capacity) return false;
        if (tail - _tailStart == _blockSlots) {
            Block* next = _spare.exchange(nullptr, std::memory_order_acquire);
            if (next == nullptr) {
                next = new (std::nothrow) Block(_blockSlots);
                if (next == nullptr || next->slots == nullptr) {
                    delete next;
                    return false;
                }
            } else {
                next->next.store(nullptr, std::memory_order_relaxed);
            }
            // Seen by the consumer through the release on _tail below.
            _tailBlock->next.store(next, std::memory_order_relaxed);
            _tailBlock = next;
            _tailStart = tail;
        }
        _tailBlock->slots[tail - _tailStart] = value;
        // Release: whatever the producer wrote before this - including into
        // objects `value` points at - is visible to the consumer that sees it.
        _tail.store(tail + 1, std::memory_order_release);
        return true;
    }

    // Consumer side.
    bool pop(T& out) {
        const size_t head = _head.load(std::memory_order_relaxed);
        const size_t tail = _tail.load(std::memory_order_acquire);
        if (head == tail) return false;
        if (head - _headStart == _blockSlots) advance(head);
        out = _headBlock->slots[head - _headStart];
        _head.store(head + 1, std::memory_order_release);
        return true;
    }

    // Consumer side: the next value, left in place; null when there is none.
    const T* peek() {
        const size_t head = _head.load(std::memory_order_relaxed);
        const size_t tail = _tail.load(std::memory_order_acquire);
        if (head == tail) return nullptr;
        if (head - _headStart == _blockSlots) advance(head);
        return &_headBlock->slots[head - _headStart];
    }

    bool empty() const {
        return _head.load(std::memory_order_acquire) == _tail.load(std::memory_order_acquire);
    }

    // Blocks the ring holds now, the spare included (for tests).
    size_t blocksHeld() const {
        size_t held = _spare.load(std::memory_order_acquire) != nullptr ? 1 : 0;
        for (Block* block = _headBlock; block != nullptr;
             block = block->next.load(std::memory_order_acquire)) {
            held++;
        }
        return held;
    }

private:
    struct Block {
        explicit Block(size_t count) : slots(new (std::nothrow) T[count]()) {}
        ~Block() { delete[] slots; }
        Block(const Block&) = delete;
        Block& operator=(const Block&) = delete;
        T* slots;
        std::atomic<Block*> next{nullptr};
    };

    // Consumer side: every slot of the head block read, and the producer
    // past it (head < tail), so the next block is linked. The one finished
    // with becomes the spare, or is freed if there is one already.
    void advance(size_t head) {
        Block* done = _headBlock;
        _headBlock = done->next.load(std::memory_order_relaxed);
        _headStart = head;
        Block* old = _spare.exchange(done, std::memory_order_release);
        delete old;
    }

    size_t _capacity = 0;
    size_t _blockSlots = 0;
    std::atomic<Block*> _spare{nullptr};
    // On their own cache lines, so the producer and consumer do not slow each
    // other down by writing to the same one.
    alignas(64) std::atomic<size_t> _head{0};
    Block* _headBlock = nullptr;
    size_t _headStart = 0;
    alignas(64) std::atomic<size_t> _tail{0};
    Block* _tailBlock = nullptr;
    size_t _tailStart = 0;
};
