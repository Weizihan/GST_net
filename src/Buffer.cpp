#include <gst/net/Buffer.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace GST {
namespace NET {

Buffer::Buffer(std::size_t initial_size)
    : _buf(initial_size), _read_idx(0), _write_idx(0) {
}

void Buffer::write(const char* data, std::size_t len) {
    if (len == 0) {
        return;
    }
    char* destination = prepare_write(len, std::numeric_limits<std::size_t>::max());
    std::memcpy(destination, data, len);
    commit_write(len);
}

char* Buffer::prepare_write(std::size_t len, std::size_t limit) {
    if (writable_bytes() < len) {
        // 搬移未读数据以复用缓冲区前部空间。
        if (readable_bytes() != 0) {
            std::memmove(_buf.data(), _buf.data() + _read_idx, readable_bytes());
        }
        _write_idx -= _read_idx;
        _read_idx = 0;
    }

    if (writable_bytes() < len) {
        if (_write_idx > limit || len > limit - _write_idx) {
            throw std::length_error("buffer exceeds frame limit");
        }
        const std::size_t growth = _buf.size() <= limit / 2 ? _buf.size() * 2 : limit;
        const std::size_t target = std::max(_write_idx + len, growth);
        // 显式确定容量，避免 vector 几何扩容在最大帧的最后几个字节越过上限。
        std::vector<char> expanded(target);
        if (_write_idx != 0) {
            std::memcpy(expanded.data(), _buf.data(), _write_idx);
        }
        _buf.swap(expanded);
    }
    return _buf.data() + _write_idx;
}

void Buffer::commit_write(std::size_t bytes) {
    _write_idx += bytes;
}

void Buffer::write(const std::string& data) {
    write(data.data(), data.size());
}

std::string_view Buffer::peek() const {
    if (readable_bytes() == 0) {
        return {};
    }
    return {_buf.data() + _read_idx, _write_idx - _read_idx};
}

void Buffer::consume(std::size_t n) {
    n = std::min(n, readable_bytes());
    _read_idx += n;
    reset_if_empty();
}

std::size_t Buffer::readable_bytes() const {
    return _write_idx - _read_idx;
}

std::size_t Buffer::capacity() const {
    return _buf.capacity();
}

void Buffer::shrink() {
    const std::size_t readable = readable_bytes();
    if (_buf.capacity() <= 64 * 1024 || readable > _buf.capacity() / 4) {
        return;
    }
    std::vector<char> smaller(std::max<std::size_t>(1024, readable));
    if (readable != 0) {
        std::memcpy(smaller.data(), _buf.data() + _read_idx, readable);
    }
    _buf.swap(smaller);
    _read_idx = 0;
    _write_idx = readable;
}

std::size_t Buffer::writable_bytes() const {
    return _buf.size() - _write_idx;
}

void Buffer::reset_if_empty() {
    if (_read_idx == _write_idx) {
        _read_idx = 0;
        _write_idx = 0;
    }
}

} // namespace NET
} // namespace GST
