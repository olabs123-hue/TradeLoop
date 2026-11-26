#include "tradeloop/command_journal.hpp"
#include <cerrno>
#include <charconv>
#include <cstring>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <array>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace tradeloop {
namespace {
std::runtime_error io_error(const std::string& what) {
    return std::runtime_error(what + ": " + std::strerror(errno));
}
std::uint32_t crc32(std::string_view bytes) {
    std::uint32_t crc = 0xFFFFFFFFu;
    for (unsigned char c : bytes) {
        crc ^= c;
        for (unsigned i = 0; i < 8; ++i)
            crc = (crc >> 1) ^ (0xEDB88320u & (0u - (crc & 1u)));
    }
    return ~crc;
}
std::vector<std::string_view> split(std::string_view text, char separator) {
    std::vector<std::string_view> parts;
    while (true) {
        const auto pos = text.find(separator);
        parts.push_back(text.substr(0, pos));
        if (pos == std::string_view::npos) break;
        text.remove_prefix(pos + 1);
    }
    return parts;
}
template <typename T> T parse_number(std::string_view text) {
    if (text.empty()) throw std::runtime_error("empty numeric journal field");
    T value{};
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size())
        throw std::runtime_error("invalid numeric journal field");
    return value;
}
std::string encode_payload(std::uint64_t seq, const Command& command) {
    if (command.kind == CommandKind::Cancel)
        return "TL1|" + std::to_string(seq) + "|C|" + std::to_string(command.cancel_id);
    const auto& x = command.order;
    return "TL1|" + std::to_string(seq) + "|N|" + std::to_string(x.id) + "|" +
           (x.side == Side::Buy ? "B" : "S") + "|" +
           (x.type == OrderType::Limit ? "L" : "M") + "|" +
           std::to_string(x.price) + "|" + std::to_string(x.quantity);
}
std::string encode(std::uint64_t seq, const Command& command) {
    const auto payload = encode_payload(seq, command);
    return payload + "|" + std::to_string(crc32(payload)) + "\n";
}
Command decode(std::string_view line, std::uint64_t expected_seq) {
    const auto last = line.rfind('|');
    if (last == std::string_view::npos) throw std::runtime_error("journal missing checksum");
    const auto payload = line.substr(0, last);
    const auto recorded_crc = parse_number<std::uint32_t>(line.substr(last + 1));
    if (crc32(payload) != recorded_crc) throw std::runtime_error("journal checksum mismatch");
    const auto parts = split(payload, '|');
    if (parts.size() < 4 || parts[0] != "TL1" ||
        parse_number<std::uint64_t>(parts[1]) != expected_seq)
        throw std::runtime_error("journal version or command sequence mismatch");
    if (parts[2] == "C" && parts.size() == 4)
        return Command::cancel(parse_number<OrderId>(parts[3]));
    if (parts[2] == "N" && parts.size() == 8) {
        if (parts[4] != "B" && parts[4] != "S") throw std::runtime_error("invalid side");
        if (parts[5] != "L" && parts[5] != "M") throw std::runtime_error("invalid order type");
        return Command::place({parse_number<OrderId>(parts[3]),
                               parts[4] == "B" ? Side::Buy : Side::Sell,
                               parts[5] == "L" ? OrderType::Limit : OrderType::Market,
                               parse_number<Price>(parts[6]),
                               parse_number<Quantity>(parts[7])});
    }
    throw std::runtime_error("malformed journal command");
}
void write_all(int fd, const std::string& bytes) {
    std::size_t written = 0;
    while (written < bytes.size()) {
        const auto result = ::write(fd, bytes.data() + written, bytes.size() - written);
        if (result < 0 && errno == EINTR) continue;
        if (result <= 0) throw io_error("journal write failed");
        written += static_cast<std::size_t>(result);
    }
}
void feed(std::uint64_t& hash, std::string_view data) {
    std::uint64_t size = data.size();
    for (int i = 0; i < 8; ++i) {
        hash = (hash ^ static_cast<unsigned char>(size & 0xFFu)) * 1099511628211ULL;
        size >>= 8;
    }
    for (unsigned char byte : data) hash = (hash ^ byte) * 1099511628211ULL;
}
void number(std::uint64_t& hash, std::uint64_t x) { feed(hash, std::to_string(x)); }
} // namespace

CommandJournal::CommandJournal(const std::string& path) {
    if (path.empty()) throw std::invalid_argument("journal path must not be empty");
    fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
    if (fd_ < 0) throw io_error("open journal failed");
    try {
        if (::flock(fd_, LOCK_EX | LOCK_NB) != 0) throw io_error("journal already locked");
        if (::lseek(fd_, 0, SEEK_SET) < 0) throw io_error("seek journal failed");
        std::string bytes;
        std::array<char, 4096> buffer{};
        while (true) {
            const auto n = ::read(fd_, buffer.data(), buffer.size());
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) throw io_error("read journal failed");
            if (n == 0) break;
            if (bytes.size() + static_cast<std::size_t>(n) > 100 * 1024 * 1024)
                throw std::runtime_error("journal over 100 MiB limit; snapshots required");
            bytes.append(buffer.data(), static_cast<std::size_t>(n));
        }
        std::size_t offset = 0;
        while (true) {
            const auto end = bytes.find('\n', offset);
            if (end == std::string::npos) break;
            const auto line = std::string_view(bytes).substr(offset, end - offset);
            if (line.size() > 256) throw std::runtime_error("journal record too large");
            commands_.push_back(decode(line, commands_.size() + 1));
            offset = end + 1;
        }
        if (offset < bytes.size()) {
            // Never silently discard a corrupt *complete* record.
            if (::ftruncate(fd_, static_cast<off_t>(offset)) != 0)
                throw io_error("truncate torn journal tail failed");
            if (::fsync(fd_) != 0) throw io_error("sync recovered journal failed");
        }
    } catch (...) {
        ::close(fd_);
        fd_ = -1;
        throw;
    }
}
CommandJournal::~CommandJournal() {
    if (fd_ >= 0) ::close(fd_);
}
std::uint64_t CommandJournal::append(const Command& command) {
    if (fd_ < 0) throw std::runtime_error("journal is closed after an I/O failure");
    const auto seq = last_sequence() + 1;
    const auto record = encode(seq, command);
    try {
        write_all(fd_, record);
        if (::fsync(fd_) != 0) throw io_error("fsync journal failed");
    } catch (...) {
        // Never allow further appends to a journal with an uncertain tail.
        ::close(fd_);
        fd_ = -1;
        throw;
    }
    commands_.push_back(command);
    return seq;
}
JournaledEngine::JournaledEngine(const std::string& path) : journal_(path) {
    for (const auto& command : journal_.commands()) {
        const auto result = apply(command);
        update_digest(command, result);
    }
}
CommandOutcome JournaledEngine::apply(const Command& command) {
    CommandOutcome result;
    result.is_cancel = command.kind == CommandKind::Cancel;
    if (result.is_cancel) result.canceled = engine_.cancel(command.cancel_id);
    else result.submit = engine_.submit(command.order);
    return result;
}
CommandOutcome JournaledEngine::execute(const Command& command) {
    journal_.append(command);
    auto result = apply(command);
    update_digest(command, result);
    return result;
}
void JournaledEngine::update_digest(const Command& command, const CommandOutcome& result) {
    feed(digest_, command.kind == CommandKind::Cancel ? "C" : "N");
    if (command.kind == CommandKind::Cancel) number(digest_, command.cancel_id);
    else {
        number(digest_, command.order.id);
        feed(digest_, command.order.side == Side::Buy ? "B" : "S");
        feed(digest_, command.order.type == OrderType::Limit ? "L" : "M");
        feed(digest_, std::to_string(command.order.price));
        number(digest_, command.order.quantity);
    }
    if (result.is_cancel) feed(digest_, result.canceled ? "cancel-ok" : "cancel-missing");
    else {
        feed(digest_, result.submit.status == OrderStatus::Accepted ? "accepted" : "rejected");
        feed(digest_, result.submit.reason);
        number(digest_, result.submit.filled);
        number(digest_, result.submit.resting);
        number(digest_, result.submit.canceled);
        for (const auto& t : result.submit.trades) {
            number(digest_, t.trade_id); number(digest_, t.maker_id);
            number(digest_, t.taker_id); feed(digest_, std::to_string(t.price));
            number(digest_, t.quantity);
        }
    }
    const auto emit_levels = [&](const std::vector<Level>& levels) {
        number(digest_, levels.size());
        for (const auto& level : levels) {
            feed(digest_, std::to_string(level.price));
            number(digest_, level.quantity);
        }
    };
    emit_levels(engine_.bids(std::numeric_limits<std::size_t>::max()));
    emit_levels(engine_.asks(std::numeric_limits<std::size_t>::max()));
}
} // namespace tradeloop
