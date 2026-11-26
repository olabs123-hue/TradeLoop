#include "tradeloop/command_journal.hpp"
#include <iomanip>
#include <iostream>
#include <stdexcept>
int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: journal_demo PATH_TO_JOURNAL\n";
        return 2;
    }
    try {
        tradeloop::JournaledEngine engine(argv[1]);
        if (!engine.command_count()) {
            engine.execute(tradeloop::Command::place({1, tradeloop::Side::Sell, tradeloop::OrderType::Limit, 100, 10}));
            engine.execute(tradeloop::Command::place({2, tradeloop::Side::Buy, tradeloop::OrderType::Limit, 101, 4}));
            engine.execute(tradeloop::Command::cancel(1));
        }
        std::cout << "journaled_commands=" << engine.command_count()
                  << " resting_orders=" << engine.engine().resting_order_count()
                  << " replay_digest=0x" << std::hex << engine.digest() << std::dec << '\n';
        std::cout << "Rerun with the same path: command count and digest should match.\n";
    } catch (const std::exception& e) {
        std::cerr << "journal error: " << e.what() << '\n';
        return 1;
    }
}
