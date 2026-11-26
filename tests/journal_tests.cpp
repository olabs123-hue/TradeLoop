#include "tradeloop/command_journal.hpp"
#ifdef NDEBUG
#undef NDEBUG
#endif
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <unistd.h>
using namespace tradeloop;
struct TempJournal {
    std::string path;
    TempJournal() {
        char p[] = "/tmp/tradeloop-journal-XXXXXX";
        const auto fd = ::mkstemp(p);
        if (fd < 0) throw std::runtime_error("mkstemp failed");
        ::close(fd);
        path = p;
    }
    ~TempJournal() { ::unlink(path.c_str()); }
};
void replay_and_restart() {
    TempJournal file;
    std::uint64_t hash = 0;
    {
        JournaledEngine instance(file.path);
        assert(instance.execute(Command::place({10, Side::Sell, OrderType::Limit, 100, 8})).submit.resting == 8);
        assert(instance.execute(Command::place({11, Side::Buy, OrderType::Limit, 101, 5})).submit.filled == 5);
        assert(instance.execute(Command::place({12, Side::Buy, OrderType::Limit, 99, 6})).submit.resting == 6);
        assert(instance.execute(Command::cancel(12)).canceled);
        assert(!instance.execute(Command::cancel(12)).canceled);
        assert(instance.execute(Command::place({10, Side::Buy, OrderType::Limit, 100, 1})).submit.status == OrderStatus::Rejected);
        assert(instance.command_count() == 6);
        assert(instance.engine().asks(1) == std::vector<Level>({{100, 3}}));
        hash = instance.digest();
    }
    for (int i = 0; i < 12; ++i) {
        JournaledEngine recovered(file.path);
        assert(recovered.command_count() == 6);
        assert(recovered.engine().asks(1) == std::vector<Level>({{100, 3}}));
        assert(recovered.digest() == hash);
    }
}
void recover_persisted_but_unapplied_command() {
    TempJournal file;
    {
        CommandJournal journal(file.path);
        journal.append(Command::place({1, Side::Sell, OrderType::Limit, 50, 2}));
        journal.append(Command::place({2, Side::Buy, OrderType::Market, 0, 1}));
        // Simulated death after fsync and before in-memory matching.
    }
    JournaledEngine recovered(file.path);
    assert(recovered.command_count() == 2);
    assert(recovered.engine().asks(1) == std::vector<Level>({{50, 1}}));
}
void torn_tail_and_corruption() {
    TempJournal file;
    {
        CommandJournal journal(file.path);
        journal.append(Command::place({1, Side::Buy, OrderType::Limit, 80, 9}));
    }
    {
        const auto fd = ::open(file.path.c_str(), O_WRONLY | O_APPEND);
        assert(fd >= 0);
        const std::string incomplete = "TL1|2|N|2|S|L|80|3|";
        assert(::write(fd, incomplete.data(), incomplete.size()) == static_cast<ssize_t>(incomplete.size()));
        ::close(fd);
    }
    {
        JournaledEngine recovered(file.path);
        assert(recovered.command_count() == 1);
        assert(recovered.engine().bids(1) == std::vector<Level>({{80, 9}}));
    }
    {
        const auto fd = ::open(file.path.c_str(), O_WRONLY | O_APPEND);
        assert(fd >= 0);
        const std::string malformed = "TL1|2|C|123|0\n";
        assert(::write(fd, malformed.data(), malformed.size()) == static_cast<ssize_t>(malformed.size()));
        ::close(fd);
    }
    bool failed_closed = false;
    try { JournaledEngine bad(file.path); (void)bad; }
    catch (const std::runtime_error&) { failed_closed = true; }
    assert(failed_closed);
}
void single_writer_lock() {
    TempJournal file;
    CommandJournal first(file.path);
    bool blocked = false;
    try { CommandJournal second(file.path); (void)second; }
    catch (const std::runtime_error&) { blocked = true; }
    assert(blocked);
}
void randomized_determinism() {
    TempJournal file;
    std::uint64_t final_digest = 0;
    {
        JournaledEngine engine(file.path);
        std::mt19937_64 rng(0xBAD5EED);
        for (std::uint64_t i = 1; i <= 2000; ++i) {
            if (i > 1 && (rng() % 8 == 0))
                engine.execute(Command::cancel(1 + rng() % (i - 1)));
            else
                engine.execute(Command::place({i, rng() % 2 ? Side::Buy : Side::Sell,
                    rng() % 5 == 0 ? OrderType::Market : OrderType::Limit,
                    90 + static_cast<Price>(rng() % 21), 1 + rng() % 8}));
        }
        final_digest = engine.digest();
        assert(engine.command_count() == 2000);
    }
    for (int trial = 0; trial < 10; ++trial) {
        JournaledEngine replay(file.path);
        assert(replay.command_count() == 2000);
        assert(replay.digest() == final_digest);
    }
}
int main() {
    replay_and_restart();
    recover_persisted_but_unapplied_command();
    torn_tail_and_corruption();
    single_writer_lock();
    randomized_determinism();
    std::cout << "PASS: durable commands, crash-window restart, torn-tail, bad CRC, writer lock, 10 deterministic replays\n";
}
