#pragma once
#include "tradeloop/matching_engine.hpp"
#include <cstdint>
#include <string>
#include <vector>

namespace tradeloop {
enum class CommandKind { NewOrder, Cancel };
struct Command {
    CommandKind kind{CommandKind::NewOrder};
    NewOrder order{};
    OrderId cancel_id{};
    static Command place(const NewOrder& x) { return {CommandKind::NewOrder, x, 0}; }
    static Command cancel(OrderId id) { return {CommandKind::Cancel, {}, id}; }
};

// Single-writer POSIX file journal: acknowledged commands are fsynced.
// Incomplete final record is truncated; corrupt complete records fail closed.
class CommandJournal {
public:
    explicit CommandJournal(const std::string& path);
    ~CommandJournal();
    CommandJournal(const CommandJournal&) = delete;
    CommandJournal& operator=(const CommandJournal&) = delete;
    const std::vector<Command>& commands() const { return commands_; }
    std::uint64_t append(const Command& command);
    std::uint64_t last_sequence() const { return static_cast<std::uint64_t>(commands_.size()); }
private:
    int fd_{-1};
    std::vector<Command> commands_;
};
struct CommandOutcome {
    bool is_cancel{false};
    SubmitResult submit{};
    bool canceled{false};
};
// FNV-1a replay digest is for repeatable regression tests, not cryptographic authentication.
class JournaledEngine {
public:
    explicit JournaledEngine(const std::string& path);
    CommandOutcome execute(const Command& command);
    const MatchingEngine& engine() const { return engine_; }
    std::uint64_t digest() const { return digest_; }
    std::uint64_t command_count() const { return journal_.last_sequence(); }
private:
    CommandOutcome apply(const Command& command);
    void update_digest(const Command& command, const CommandOutcome& result);
    CommandJournal journal_;
    MatchingEngine engine_;
    std::uint64_t digest_{14695981039346656037ULL};
};
} // namespace tradeloop
