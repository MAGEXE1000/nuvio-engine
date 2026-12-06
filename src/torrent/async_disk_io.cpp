#include "torrent/async_disk_io.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <boost/asio/error.hpp>
#include <boost/asio/post.hpp>
#include <libtorrent/add_torrent_params.hpp>
#include <libtorrent/aux_/directory.hpp>
#include <libtorrent/aux_/disk_buffer_pool.hpp>
#include <libtorrent/aux_/path.hpp>
#include <libtorrent/aux_/posix_part_file.hpp>
#include <libtorrent/aux_/storage_free_list.hpp>
#include <libtorrent/aux_/storage_utils.hpp>
#include <libtorrent/aux_/vector.hpp>
#include <libtorrent/disk_buffer_holder.hpp>
#include <libtorrent/disk_observer.hpp>
#include <libtorrent/error_code.hpp>
#include <libtorrent/file_storage.hpp>
#include <libtorrent/hasher.hpp>
#include <libtorrent/hex.hpp>
#include <libtorrent/operations.hpp>
#include <libtorrent/peer_request.hpp>
#include <libtorrent/performance_counters.hpp>
#include <libtorrent/posix_disk_io.hpp>
#include <libtorrent/session_handle.hpp>
#include <libtorrent/settings_pack.hpp>
#include <libtorrent/stat_cache.hpp>
#include <libtorrent/storage_defs.hpp>
#include <libtorrent/time.hpp>
#include <libtorrent/torrent_status.hpp>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <winioctl.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace nuvio::torrent {
namespace {

constexpr std::size_t max_cached_handles_regular = 64;
constexpr std::size_t max_cached_handles_piece_files = 16;
constexpr int hash_chunk_bytes = 256 * 1024;

#if defined(_WIN32)

class ThreadLocalEvent {
public:
    ThreadLocalEvent() : handle_(::CreateEventW(nullptr, TRUE, FALSE, nullptr)) {}

    ~ThreadLocalEvent() {
        if (handle_ != nullptr) {
            ::CloseHandle(handle_);
        }
    }

    ThreadLocalEvent(const ThreadLocalEvent&) = delete;
    ThreadLocalEvent& operator=(const ThreadLocalEvent&) = delete;

    [[nodiscard]] HANDLE get() const noexcept {
        return handle_;
    }

private:
    HANDLE handle_ = nullptr;
};

HANDLE thread_io_event() {
    thread_local ThreadLocalEvent event;
    return event.get();
}

bool set_sparse_overlapped(const HANDLE handle) {
    OVERLAPPED ov{};
    const auto event = thread_io_event();
    if (event != nullptr) {
        ::ResetEvent(event);
        ov.hEvent = event;
    }
    DWORD returned = 0;
    if (::DeviceIoControl(
            handle,
            FSCTL_SET_SPARSE,
            nullptr,
            0,
            nullptr,
            0,
            &returned,
            &ov
        )) {
        return true;
    }
    if (::GetLastError() == ERROR_IO_PENDING) {
        return ::GetOverlappedResult(handle, &ov, &returned, TRUE) != 0;
    }
    return false;
}

#endif

class CachedFileHandle {
public:
#if defined(_WIN32)
    CachedFileHandle(const HANDLE handle, const bool writable) noexcept
        : handle_(handle),
          writable_(writable) {}

    ~CachedFileHandle() {
        if (handle_ != INVALID_HANDLE_VALUE) {
            ::CloseHandle(handle_);
        }
    }
#else
    CachedFileHandle(const int fd, const bool writable) noexcept
        : fd_(fd),
          writable_(writable) {}

    ~CachedFileHandle() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
#endif

    CachedFileHandle(const CachedFileHandle&) = delete;
    CachedFileHandle& operator=(const CachedFileHandle&) = delete;

    [[nodiscard]] bool writable() const noexcept {
        return writable_;
    }

    int pread(
        const std::int64_t offset,
        lt::span<char> buf,
        lt::file_index_t const file_index,
        lt::storage_error& ec
    ) const {
        ec.operation = lt::operation_t::file_read;
        if (offset < 0 || buf.empty()) {
            return 0;
        }
        std::size_t total = 0;
        const auto target = static_cast<std::size_t>(buf.size());
#if defined(_WIN32)
        const auto event = thread_io_event();
        if (event == nullptr) {
            ec.ec.assign(static_cast<int>(::GetLastError()), lt::system_category());
            ec.file(file_index);
            return -1;
        }
        while (total < target) {
            const auto pos = static_cast<std::uint64_t>(offset) + total;
            const auto chunk = static_cast<DWORD>(std::min<std::size_t>(
                target - total,
                static_cast<std::size_t>(std::numeric_limits<DWORD>::max())
            ));
            OVERLAPPED ov{};
            ov.Offset = static_cast<DWORD>(pos & 0xffffffffULL);
            ov.OffsetHigh = static_cast<DWORD>(pos >> 32U);
            ::ResetEvent(event);
            ov.hEvent = event;
            DWORD transferred = 0;
            BOOL ok = ::ReadFile(handle_, buf.data() + total, chunk, &transferred, &ov);
            if (!ok) {
                const DWORD err = ::GetLastError();
                if (err == ERROR_IO_PENDING) {
                    ok = ::GetOverlappedResult(handle_, &ov, &transferred, TRUE);
                    if (!ok) {
                        const DWORD ov_err = ::GetLastError();
                        if (ov_err == ERROR_HANDLE_EOF) {
                            break;
                        }
                        ec.ec.assign(static_cast<int>(ov_err), lt::system_category());
                        ec.file(file_index);
                        return -1;
                    }
                } else if (err == ERROR_HANDLE_EOF) {
                    break;
                } else {
                    ec.ec.assign(static_cast<int>(err), lt::system_category());
                    ec.file(file_index);
                    return -1;
                }
            }
            if (transferred == 0) {
                break;
            }
            total += static_cast<std::size_t>(transferred);
        }
#else
        while (total < target) {
            const auto pos = offset + static_cast<std::int64_t>(total);
            const auto n = ::pread(
                fd_,
                buf.data() + total,
                target - total,
                static_cast<off_t>(pos)
            );
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                ec.ec.assign(errno, lt::generic_category());
                ec.file(file_index);
                return -1;
            }
            if (n == 0) {
                break;
            }
            total += static_cast<std::size_t>(n);
        }
#endif
        if (total == 0) {
            ec.ec.assign(lt::errors::file_too_short, lt::libtorrent_category());
            ec.file(file_index);
            return -1;
        }
        return static_cast<int>(total);
    }

    int pwrite(
        const std::int64_t offset,
        lt::span<char const> buf,
        lt::file_index_t const file_index,
        lt::storage_error& ec
    ) const {
        ec.operation = lt::operation_t::file_write;
        if (offset < 0 || buf.empty()) {
            return 0;
        }
        std::size_t total = 0;
        const auto target = static_cast<std::size_t>(buf.size());
#if defined(_WIN32)
        const auto event = thread_io_event();
        if (event == nullptr) {
            ec.ec.assign(static_cast<int>(::GetLastError()), lt::system_category());
            ec.file(file_index);
            return -1;
        }
        while (total < target) {
            const auto pos = static_cast<std::uint64_t>(offset) + total;
            const auto chunk = static_cast<DWORD>(std::min<std::size_t>(
                target - total,
                static_cast<std::size_t>(std::numeric_limits<DWORD>::max())
            ));
            OVERLAPPED ov{};
            ov.Offset = static_cast<DWORD>(pos & 0xffffffffULL);
            ov.OffsetHigh = static_cast<DWORD>(pos >> 32U);
            ::ResetEvent(event);
            ov.hEvent = event;
            DWORD transferred = 0;
            BOOL ok = ::WriteFile(handle_, buf.data() + total, chunk, &transferred, &ov);
            if (!ok) {
                const DWORD err = ::GetLastError();
                if (err == ERROR_IO_PENDING) {
                    ok = ::GetOverlappedResult(handle_, &ov, &transferred, TRUE);
                    if (!ok) {
                        ec.ec.assign(static_cast<int>(::GetLastError()), lt::system_category());
                        ec.file(file_index);
                        return -1;
                    }
                } else {
                    ec.ec.assign(static_cast<int>(err), lt::system_category());
                    ec.file(file_index);
                    return -1;
                }
            }
            if (transferred == 0) {
                ec.ec.assign(lt::errors::file_too_short, lt::libtorrent_category());
                ec.file(file_index);
                return -1;
            }
            total += static_cast<std::size_t>(transferred);
        }
#else
        while (total < target) {
            const auto pos = offset + static_cast<std::int64_t>(total);
            const auto n = ::pwrite(
                fd_,
                buf.data() + total,
                target - total,
                static_cast<off_t>(pos)
            );
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                ec.ec.assign(errno, lt::generic_category());
                ec.file(file_index);
                return -1;
            }
            if (n == 0) {
                ec.ec.assign(lt::errors::file_too_short, lt::libtorrent_category());
                ec.file(file_index);
                return -1;
            }
            total += static_cast<std::size_t>(n);
        }
#endif
        return static_cast<int>(total);
    }

private:
#if defined(_WIN32)
    HANDLE handle_ = INVALID_HANDLE_VALUE;
#else
    int fd_ = -1;
#endif
    bool writable_ = false;
};

struct AsyncTorrentStorage;

enum class DiskJobType {
    read,
    write,
    hash,
    hash2,
    move_storage,
    release_files,
    delete_files,
    check_files,
    rename_file,
    stop_torrent,
    set_file_priority,
    clear_piece,
};

struct DiskJob {
    DiskJobType type = DiskJobType::read;
    bool is_fence = false;
    bool aborted = false;
    std::shared_ptr<AsyncTorrentStorage> storage;
    lt::peer_request request{};
    lt::piece_index_t piece{0};
    int offset = 0;
    lt::disk_job_flags_t flags{};
    lt::disk_buffer_holder write_buffer;
    std::vector<char> large_write_buffer;
    lt::span<lt::sha256_hash> block_hashes{};
    std::string path_arg;
    lt::move_flags_t move_flags = lt::move_flags_t::always_replace_files;
    lt::remove_flags_t remove_flags{};
    lt::file_index_t file_index{0};
    lt::add_torrent_params const* resume_data = nullptr;
    lt::aux::vector<std::string, lt::file_index_t> links;
    lt::aux::vector<lt::download_priority_t, lt::file_index_t> file_priorities;

    std::function<void(lt::disk_buffer_holder, lt::storage_error const&)> read_handler;
    std::function<void(lt::storage_error const&)> write_handler;
    std::function<void(lt::piece_index_t, lt::sha1_hash const&, lt::storage_error const&)>
        hash_handler;
    std::function<void(lt::piece_index_t, lt::sha256_hash const&, lt::storage_error const&)>
        hash2_handler;
    std::function<void(lt::status_t, std::string const&, lt::storage_error const&)> move_handler;
    std::function<void()> void_handler;
    std::function<void(lt::status_t, lt::storage_error const&)> check_handler;
    std::function<void(std::string const&, lt::file_index_t, lt::storage_error const&)>
        rename_handler;
    std::function<void(
        lt::storage_error const&,
        lt::aux::vector<lt::download_priority_t, lt::file_index_t>
    )> prio_handler;
    std::function<void(lt::piece_index_t)> clear_handler;
};

struct AsyncTorrentStorage {
    AsyncTorrentStorage(
        lt::storage_params const& params,
        std::shared_ptr<void> owner_ref,
        const bool use_piece_files
    )
        : owner(std::move(owner_ref)),
          files_ref(params.files),
          save_path(params.path),
          file_priority(params.priorities),
          part_file_name("." + lt::aux::to_hex(params.info_hash) + ".parts"),
          piece_files(use_piece_files) {
        if (params.mapped_files) {
            mapped_files = std::make_unique<lt::file_storage>(*params.mapped_files);
        }
    }

    ~AsyncTorrentStorage() {
        release_open_handles();
        lt::error_code ignored;
        if (part_file) {
            part_file->flush_metadata(ignored);
        }
    }

    [[nodiscard]] lt::file_storage const& files() const {
        return mapped_files ? *mapped_files : files_ref;
    }

    void release_open_handles() {
        std::unique_lock lock(open_files_mutex);
        open_files.clear();
    }

    void close_handle_for_path(const std::string& path) {
        std::unique_lock lock(open_files_mutex);
        open_files.erase(path);
    }

    std::shared_ptr<CachedFileHandle> acquire_handle(
        const std::string& path,
        const bool need_write,
        const lt::file_index_t file_index,
        lt::storage_error& ec
    ) {
        {
            std::shared_lock lock(open_files_mutex);
            const auto found = open_files.find(path);
            if (found != open_files.end() && (!need_write || found->second->writable())) {
                return found->second;
            }
        }

        std::unique_lock lock(open_files_mutex);
        if (const auto found = open_files.find(path);
            found != open_files.end() && (!need_write || found->second->writable())) {
            return found->second;
        }

        auto opened = open_native_handle(path, need_write, file_index, ec);
        if (!opened) {
            return nullptr;
        }

        const auto limit = piece_files
            ? max_cached_handles_piece_files
            : max_cached_handles_regular;
        if (open_files.size() >= limit && !open_files.contains(path)) {
            open_files.erase(open_files.begin());
        }
        open_files.insert_or_assign(path, opened);
        return opened;
    }

    void need_partfile_locked() {
        if (part_file) {
            return;
        }
        part_file = std::make_unique<lt::aux::posix_part_file>(
            save_path,
            part_file_name,
            files().num_pieces(),
            files().piece_length()
        );
    }

    [[nodiscard]] bool uses_partfile(const lt::file_index_t index) const {
        if (index >= use_partfile.end_index()) {
            return true;
        }
        return use_partfile[index];
    }

    void set_use_partfile(const lt::file_index_t index, const bool enable) {
        if (index >= use_partfile.end_index()) {
            if (enable) {
                return;
            }
            use_partfile.resize(static_cast<int>(index) + 1, true);
        }
        use_partfile[index] = enable;
    }

    int read(
        lt::span<char> buffer,
        const lt::piece_index_t piece,
        const int offset,
        lt::storage_error& error
    ) {
        return lt::aux::readwrite(
            files(),
            buffer,
            piece,
            offset,
            error,
            [this, piece](
                const lt::file_index_t file_index,
                std::int64_t file_offset,
                lt::span<char> buf,
                lt::storage_error& ec
            ) -> int {
                if (files().pad_file_at(file_index)) {
                    return lt::aux::read_zeroes(buf);
                }
                if (!piece_files && file_index < file_priority.end_index() &&
                    file_priority[file_index] == lt::dont_download &&
                    uses_partfile(file_index)) {
                    std::lock_guard lock(partfile_mutex);
                    if (!part_file) {
                        ec.ec.assign(lt::errors::file_too_short, lt::libtorrent_category());
                        ec.operation = lt::operation_t::partfile_read;
                        return -1;
                    }
                    lt::error_code e;
                    const auto map = files().map_file(file_index, file_offset, 0);
                    const int ret = part_file->read(buf, map.piece, map.start, e);
                    if (e) {
                        ec.ec = e;
                        ec.operation = lt::operation_t::partfile_read;
                        return -1;
                    }
                    return ret;
                }

                std::string path;
                if (piece_files) {
                    path = lt::nuvio_piece_path(save_path, piece);
                    file_offset += files().file_offset(file_index) -
                        static_cast<std::int64_t>(static_cast<int>(piece)) *
                            files().piece_length();
                } else {
                    path = files().file_path(file_index, save_path);
                }
                const auto handle = acquire_handle(path, false, file_index, ec);
                if (!handle) {
                    return -1;
                }
                return handle->pread(file_offset, buf, file_index, ec);
            }
        );
    }

    int write(
        lt::span<char> buffer,
        const lt::piece_index_t piece,
        const int offset,
        lt::storage_error& error
    ) {
        return lt::aux::readwrite(
            files(),
            buffer,
            piece,
            offset,
            error,
            [this, piece](
                const lt::file_index_t file_index,
                std::int64_t file_offset,
                lt::span<char> buf,
                lt::storage_error& ec
            ) -> int {
                if (files().pad_file_at(file_index)) {
                    return static_cast<int>(buf.size());
                }
                if (!piece_files && file_index < file_priority.end_index() &&
                    file_priority[file_index] == lt::dont_download &&
                    uses_partfile(file_index)) {
                    std::lock_guard lock(partfile_mutex);
                    need_partfile_locked();
                    lt::error_code e;
                    const auto map = files().map_file(file_index, file_offset, 0);
                    const int ret = part_file->write(buf, map.piece, map.start, e);
                    if (e) {
                        ec.ec = e;
                        ec.operation = lt::operation_t::partfile_write;
                        return -1;
                    }
                    return ret;
                }

                std::string path;
                if (piece_files) {
                    path = lt::nuvio_piece_path(save_path, piece);
                    file_offset += files().file_offset(file_index) -
                        static_cast<std::int64_t>(static_cast<int>(piece)) *
                            files().piece_length();
                } else {
                    path = files().file_path(file_index, save_path);
                }
                const auto handle = acquire_handle(path, true, file_index, ec);
                if (!handle) {
                    return -1;
                }
                const int ret = handle->pwrite(
                    file_offset,
                    lt::span<char const>(buf.data(), buf.size()),
                    file_index,
                    ec
                );
                if (!piece_files && ret > 0) {
                    std::lock_guard lock(stat_cache_mutex);
                    stat_cache.set_dirty(file_index);
                }
                return ret;
            }
        );
    }

    lt::status_t initialize(lt::storage_error& ec) {
        if (piece_files) {
            lt::create_directories(lt::nuvio_piece_directory(save_path), ec.ec);
            if (ec.ec) {
                ec.operation = lt::operation_t::mkdir;
            }
            return lt::status_t::no_error;
        }
        std::lock_guard stat_lock(stat_cache_mutex);
        stat_cache.reserve(files().num_files());
        lt::file_storage const& fs = files();
        lt::status_t ret{};
        for (lt::file_index_t i(0); i < file_priority.end_index(); ++i) {
            if (file_priority[i] != lt::dont_download || fs.pad_file_at(i)) {
                continue;
            }
            lt::file_status s;
            const std::string file_path = fs.file_path(i, save_path);
            lt::error_code err;
            lt::stat_file(file_path, &s, err);
            if (s.file_size > fs.file_size(i)) {
                ret = ret | lt::status_t::oversized_file;
            }
            if (!err) {
                set_use_partfile(i, false);
            } else {
                std::lock_guard pf_lock(partfile_mutex);
                need_partfile_locked();
            }
        }
        lt::aux::initialize_storage(
            fs,
            save_path,
            stat_cache,
            file_priority,
            [this](const lt::file_index_t file_index, lt::storage_error& e) {
                const auto path = files().file_path(file_index, save_path);
                static_cast<void>(acquire_handle(path, true, file_index, e));
            },
            lt::aux::create_symlink,
            [&ret](lt::file_index_t, std::int64_t) {
                ret = ret | lt::status_t::oversized_file;
            },
            ec
        );
        return ret;
    }

    bool has_any_file(lt::storage_error& error) {
        if (piece_files) {
            lt::error_code ec;
            for (lt::aux::directory entries(lt::nuvio_piece_directory(save_path), ec);
                 !ec && !entries.done();
                 entries.next(ec)) {
                const auto name = entries.file();
                if (name != "." && name != "..") {
                    return true;
                }
            }
            return false;
        }
        std::lock_guard lock(stat_cache_mutex);
        stat_cache.reserve(files().num_files());
        return lt::aux::has_any_file(files(), save_path, stat_cache, error);
    }

    bool verify_resume_data(
        lt::add_torrent_params const& rd,
        lt::aux::vector<std::string, lt::file_index_t> const& links,
        lt::storage_error& ec
    ) {
        if (piece_files) {
            for (lt::piece_index_t piece{}; piece < rd.have_pieces.end_index(); ++piece) {
                if (!rd.have_pieces[piece]) {
                    continue;
                }
                if (piece >= files().end_piece()) {
                    return false;
                }
                int end = 0;
                int required = 0;
                for (auto const& slice : files().map_block(piece, 0, files().piece_size(piece))) {
                    end += static_cast<int>(slice.size);
                    if (!files().pad_file_at(slice.file_index)) {
                        required = end;
                    }
                }
                if (required == 0) {
                    continue;
                }
                lt::file_status status;
                lt::error_code size_error;
                lt::stat_file(lt::nuvio_piece_path(save_path, piece), &status, size_error);
                if (size_error || status.file_size < required) {
                    return false;
                }
            }
            return true;
        }
        std::lock_guard lock(stat_cache_mutex);
        return lt::aux::verify_resume_data(
            rd,
            links,
            files(),
            file_priority,
            stat_cache,
            save_path,
            ec
        );
    }

    void set_file_priority(
        lt::aux::vector<lt::download_priority_t, lt::file_index_t>& prio,
        lt::storage_error& ec
    ) {
        if (piece_files) {
            return;
        }
        if (prio.size() > file_priority.size()) {
            file_priority.resize(prio.size(), lt::default_priority);
        }
        lt::file_storage const& fs = files();
        for (lt::file_index_t i(0); i < prio.end_index(); ++i) {
            if (fs.pad_file_at(i)) {
                continue;
            }
            const auto old_prio = file_priority[i];
            const auto new_prio = prio[i];
            if (old_prio == lt::dont_download && new_prio != lt::dont_download) {
                std::lock_guard pf_lock(partfile_mutex);
                if (part_file && uses_partfile(i)) {
                    const auto path = fs.file_path(i, save_path);
                    part_file->export_file(
                        [this, &path, i, &ec](const std::int64_t file_offset, lt::span<char> buf) {
                            const auto handle = acquire_handle(path, true, i, ec);
                            if (!handle || ec) {
                                return;
                            }
                            static_cast<void>(handle->pwrite(
                                file_offset,
                                lt::span<char const>(buf.data(), buf.size()),
                                i,
                                ec
                            ));
                        },
                        fs.file_offset(i),
                        fs.file_size(i),
                        ec.ec
                    );
                    if (ec) {
                        ec.file(i);
                        ec.operation = lt::operation_t::partfile_write;
                        prio = file_priority;
                        return;
                    }
                }
            } else if (old_prio != lt::dont_download && new_prio == lt::dont_download) {
                const std::string fp = fs.file_path(i, save_path);
                close_handle_for_path(fp);
                const bool file_exists = lt::exists(fp, ec.ec);
                if (ec.ec) {
                    ec.file(i);
                    ec.operation = lt::operation_t::file_stat;
                    prio = file_priority;
                    return;
                }
                set_use_partfile(i, !file_exists);
            }
            ec.ec.clear();
            file_priority[i] = new_prio;
            if (file_priority[i] == lt::dont_download && uses_partfile(i)) {
                std::lock_guard pf_lock(partfile_mutex);
                need_partfile_locked();
            }
        }
        std::lock_guard pf_lock(partfile_mutex);
        if (part_file) {
            part_file->flush_metadata(ec.ec);
        }
        if (ec) {
            ec.file(lt::torrent_status::error_file_partfile);
            ec.operation = lt::operation_t::partfile_write;
        }
    }

    void release_files() {
        release_open_handles();
        {
            std::lock_guard lock(stat_cache_mutex);
            stat_cache.clear();
        }
        std::lock_guard pf_lock(partfile_mutex);
        if (part_file) {
            lt::error_code ignored;
            part_file->flush_metadata(ignored);
        }
    }

    void delete_files(const lt::remove_flags_t options, lt::storage_error& error) {
        release_open_handles();
        {
            std::lock_guard pf_lock(partfile_mutex);
            if (part_file) {
                part_file.reset();
            }
        }
        if (piece_files) {
            if (options & lt::session_handle::delete_files) {
                lt::remove_all(lt::nuvio_piece_directory(save_path), error.ec);
            }
            if (error.ec) {
                error.operation = lt::operation_t::file_remove;
            }
            return;
        }
        lt::aux::delete_files(files(), save_path, part_file_name, options, error);
    }

    std::pair<lt::status_t, std::string> move_storage(
        const std::string& destination,
        const lt::move_flags_t flags,
        lt::storage_error& ec
    ) {
        release_open_handles();
        if (piece_files) {
            ec.ec = lt::error_code(
                boost::system::errc::operation_not_supported,
                lt::generic_category()
            );
            ec.operation = lt::operation_t::file_rename;
            return {lt::status_t::fatal_disk_error, save_path};
        }
        lt::status_t ret{};
        auto move_partfile = [&](const std::string& new_save_path, lt::error_code& e) {
            std::lock_guard pf_lock(partfile_mutex);
            if (!part_file) {
                return;
            }
            part_file->move_partfile(new_save_path, e);
        };
        std::tie(ret, save_path) = lt::aux::move_storage(
            files(),
            save_path,
            destination,
            std::move(move_partfile),
            flags,
            ec
        );
        {
            std::lock_guard lock(stat_cache_mutex);
            stat_cache.clear();
        }
        return {ret, save_path};
    }

    void rename_file(
        const lt::file_index_t index,
        const std::string& new_filename,
        lt::storage_error& ec
    ) {
        if (index < lt::file_index_t(0) || index >= files().end_file()) {
            return;
        }
        if (piece_files) {
            if (!mapped_files) {
                mapped_files = std::make_unique<lt::file_storage>(files());
            }
            mapped_files->rename_file(index, new_filename);
            return;
        }
        const std::string old_name = files().file_path(index, save_path);
        close_handle_for_path(old_name);
        if (lt::exists(old_name, ec.ec)) {
            std::string new_path;
            if (lt::is_complete(new_filename)) {
                new_path = new_filename;
            } else {
                new_path = lt::combine_path(save_path, new_filename);
            }
            const std::string new_dir = lt::parent_path(new_path);
            lt::error_code best_effort;
            if (lt::exists(new_path, best_effort)) {
                ec.ec = lt::error_code(boost::system::errc::file_exists, lt::generic_category());
                ec.file(index);
                ec.operation = lt::operation_t::file_rename;
                return;
            }
            lt::create_directories(new_dir, ec.ec);
            if (ec.ec) {
                ec.file(index);
                ec.operation = lt::operation_t::file_rename;
                return;
            }
            lt::rename(old_name, new_path, ec.ec);
            if (ec.ec == boost::system::errc::no_such_file_or_directory) {
                ec.ec.clear();
            }
            if (ec) {
                ec.file(index);
                ec.operation = lt::operation_t::file_rename;
                return;
            }
        } else if (ec.ec) {
            ec.file(index);
            ec.operation = lt::operation_t::file_rename;
            return;
        }
        if (!mapped_files) {
            mapped_files = std::make_unique<lt::file_storage>(files());
        }
        mapped_files->rename_file(index, new_filename);
    }

    static std::shared_ptr<CachedFileHandle> open_native_handle(
        const std::string& path,
        const bool need_write,
        const lt::file_index_t file_index,
        lt::storage_error& ec
    ) {
#if defined(_WIN32)
        const auto native_path = lt::convert_to_native_path_string(path);
        const DWORD access = need_write ? (GENERIC_READ | GENERIC_WRITE) : GENERIC_READ;
        const DWORD share = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
        const DWORD disposition = need_write ? OPEN_ALWAYS : OPEN_EXISTING;
        const DWORD flags = FILE_ATTRIBUTE_NORMAL | FILE_FLAG_RANDOM_ACCESS | FILE_FLAG_OVERLAPPED;

        HANDLE handle = ::CreateFileW(
            native_path.c_str(),
            access,
            share,
            nullptr,
            disposition,
            flags,
            nullptr
        );
        if (handle == INVALID_HANDLE_VALUE) {
            const DWORD err = ::GetLastError();
            if (need_write &&
                (err == ERROR_PATH_NOT_FOUND || err == ERROR_FILE_NOT_FOUND ||
                 err == ERROR_IO_DEVICE)) {
                lt::error_code dir_ec;
                lt::create_directories(lt::parent_path(path), dir_ec);
                if (dir_ec) {
                    ec.ec = dir_ec;
                    ec.file(file_index);
                    ec.operation = lt::operation_t::mkdir;
                    return nullptr;
                }
                handle = ::CreateFileW(
                    native_path.c_str(),
                    access,
                    share,
                    nullptr,
                    disposition,
                    flags,
                    nullptr
                );
            }
        }
        if (handle == INVALID_HANDLE_VALUE) {
            ec.ec.assign(static_cast<int>(::GetLastError()), lt::system_category());
            ec.file(file_index);
            ec.operation = lt::operation_t::file_open;
            return nullptr;
        }
        if (need_write) {
            static_cast<void>(set_sparse_overlapped(handle));
        }
        return std::make_shared<CachedFileHandle>(handle, need_write);
#else
        int flags = need_write ? (O_RDWR | O_CREAT) : O_RDONLY;
#if defined(O_CLOEXEC)
        flags |= O_CLOEXEC;
#endif
        int fd = -1;
        do {
            fd = ::open(path.c_str(), flags, 0666);
        } while (fd < 0 && errno == EINTR);
        if (fd < 0 && need_write && errno == ENOENT) {
            lt::error_code dir_ec;
            lt::create_directories(lt::parent_path(path), dir_ec);
            if (dir_ec) {
                ec.ec = dir_ec;
                ec.file(file_index);
                ec.operation = lt::operation_t::mkdir;
                return nullptr;
            }
            do {
                fd = ::open(path.c_str(), flags, 0666);
            } while (fd < 0 && errno == EINTR);
        }
        if (fd < 0) {
            ec.ec.assign(errno, lt::generic_category());
            ec.file(file_index);
            ec.operation = lt::operation_t::file_open;
            return nullptr;
        }
        return std::make_shared<CachedFileHandle>(fd, need_write);
#endif
    }

    std::shared_ptr<void> owner;
    lt::file_storage const& files_ref;
    std::unique_ptr<lt::file_storage> mapped_files;
    std::string save_path;
    std::mutex stat_cache_mutex;
    lt::stat_cache stat_cache;
    lt::aux::vector<lt::download_priority_t, lt::file_index_t> file_priority;
    lt::aux::vector<bool, lt::file_index_t> use_partfile;
    std::string part_file_name;
    std::mutex partfile_mutex;
    std::unique_ptr<lt::aux::posix_part_file> part_file;
    const bool piece_files;

    std::shared_mutex open_files_mutex;
    std::unordered_map<std::string, std::shared_ptr<CachedFileHandle>> open_files;

    // Guarded by AsyncDiskIo::queue_mutex_
    std::size_t in_flight = 0;
    bool fence_active = false;
    std::deque<DiskJob> deferred_jobs;
};

class AsyncDiskIo final : public lt::disk_interface, public lt::buffer_allocator_interface {
public:
    AsyncDiskIo(
        lt::io_context& ios,
        lt::settings_interface const& settings,
        lt::counters& stats,
        const bool piece_files
    )
        : settings_(settings),
          buffer_pool_(ios),
          stats_counters_(stats),
          ios_(ios),
          piece_files_(piece_files) {
        buffer_pool_.set_settings(settings_);
        const int configured = settings_.get_int(lt::settings_pack::aio_threads);
        const auto worker_count = static_cast<std::size_t>(std::clamp(configured, 4, 12));
        workers_.reserve(worker_count);
        for (std::size_t i = 0; i < worker_count; ++i) {
            workers_.emplace_back([this] { worker_loop(); });
        }
    }

    ~AsyncDiskIo() override {
        abort(true);
    }

    void settings_updated() override {
        buffer_pool_.set_settings(settings_);
    }

    lt::storage_holder new_torrent(
        lt::storage_params const& params,
        std::shared_ptr<void> const& owner
    ) override {
        const lt::storage_index_t idx = free_slots_.new_index(torrents_.end_index());
        auto storage = std::make_shared<AsyncTorrentStorage>(params, owner, piece_files_);
        if (idx == torrents_.end_index()) {
            torrents_.emplace_back(std::move(storage));
        } else {
            torrents_[idx] = std::move(storage);
        }
        return lt::storage_holder(idx, *this);
    }

    void remove_torrent(const lt::storage_index_t idx) override {
        if (idx >= lt::storage_index_t(0) && idx < torrents_.end_index()) {
            torrents_[idx].reset();
            free_slots_.add(idx);
        }
    }

    void abort(const bool wait) override {
        {
            std::lock_guard lock(queue_mutex_);
            aborted_ = true;
            if (wait) {
                stopping_ = true;
            }
            for (auto& job : urgent_jobs_) {
                if (job.type == DiskJobType::hash &&
                    (job.flags & lt::disk_interface::volatile_read)) {
                    job.aborted = true;
                }
            }
        }
        queue_cv_.notify_all();

        if (!wait) {
            return;
        }
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        workers_.clear();
        for (auto& storage : torrents_) {
            if (storage) {
                storage->release_open_handles();
            }
        }
    }

    void async_read(
        const lt::storage_index_t storage,
        lt::peer_request const& r,
        std::function<void(lt::disk_buffer_holder, lt::storage_error const&)> handler,
        const lt::disk_job_flags_t flags
    ) override {
        DiskJob job{};
        job.type = DiskJobType::read;
        job.storage = torrents_[storage];
        job.request = r;
        job.flags = flags;
        job.read_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    bool async_write(
        const lt::storage_index_t storage,
        lt::peer_request const& r,
        char const* buf,
        std::shared_ptr<lt::disk_observer> observer,
        std::function<void(lt::storage_error const&)> handler,
        const lt::disk_job_flags_t flags
    ) override {
        bool exceeded = false;
        DiskJob job{};
        job.type = DiskJobType::write;
        job.storage = torrents_[storage];
        job.request = r;
        job.flags = flags;
        job.write_handler = std::move(handler);

        if (r.length > 0 && r.length <= lt::default_block_size) {
            char* allocated = buffer_pool_.allocate_buffer(
                exceeded,
                std::move(observer),
                "receive buffer"
            );
            if (allocated == nullptr) {
                lt::storage_error error;
                error.ec = lt::errors::no_memory;
                error.operation = lt::operation_t::alloc_cache_piece;
                boost::asio::post(ios_, [h = std::move(job.write_handler), error] {
                    h(error);
                });
                return true;
            }
            std::memcpy(allocated, buf, static_cast<std::size_t>(r.length));
            job.write_buffer = lt::disk_buffer_holder(
                buffer_pool_,
                allocated,
                lt::default_block_size
            );
        } else if (r.length > 0) {
            job.large_write_buffer.assign(buf, buf + r.length);
        }

        enqueue_job(std::move(job));
        return exceeded;
    }

    void async_hash(
        const lt::storage_index_t storage,
        const lt::piece_index_t piece,
        lt::span<lt::sha256_hash> block_hashes,
        const lt::disk_job_flags_t flags,
        std::function<void(lt::piece_index_t, lt::sha1_hash const&, lt::storage_error const&)>
            handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::hash;
        job.storage = torrents_[storage];
        job.piece = piece;
        job.block_hashes = block_hashes;
        job.flags = flags;
        job.hash_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_hash2(
        const lt::storage_index_t storage,
        const lt::piece_index_t piece,
        const int offset,
        const lt::disk_job_flags_t flags,
        std::function<void(lt::piece_index_t, lt::sha256_hash const&, lt::storage_error const&)>
            handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::hash2;
        job.storage = torrents_[storage];
        job.piece = piece;
        job.offset = offset;
        job.flags = flags;
        job.hash2_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_move_storage(
        const lt::storage_index_t storage,
        std::string p,
        const lt::move_flags_t flags,
        std::function<void(lt::status_t, std::string const&, lt::storage_error const&)> handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::move_storage;
        job.is_fence = true;
        job.storage = torrents_[storage];
        job.path_arg = std::move(p);
        job.move_flags = flags;
        job.move_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_release_files(
        const lt::storage_index_t storage,
        std::function<void()> handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::release_files;
        job.is_fence = true;
        job.storage = torrents_[storage];
        job.void_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_delete_files(
        const lt::storage_index_t storage,
        const lt::remove_flags_t options,
        std::function<void(lt::storage_error const&)> handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::delete_files;
        job.is_fence = true;
        job.storage = torrents_[storage];
        job.remove_flags = options;
        job.write_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_check_files(
        const lt::storage_index_t storage,
        lt::add_torrent_params const* resume_data,
        lt::aux::vector<std::string, lt::file_index_t> links,
        std::function<void(lt::status_t, lt::storage_error const&)> handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::check_files;
        job.is_fence = true;
        job.storage = torrents_[storage];
        job.resume_data = resume_data;
        job.links = std::move(links);
        job.check_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_rename_file(
        const lt::storage_index_t storage,
        const lt::file_index_t idx,
        std::string name,
        std::function<void(std::string const&, lt::file_index_t, lt::storage_error const&)> handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::rename_file;
        job.is_fence = true;
        job.storage = torrents_[storage];
        job.file_index = idx;
        job.path_arg = std::move(name);
        job.rename_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_stop_torrent(
        const lt::storage_index_t storage,
        std::function<void()> handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::stop_torrent;
        job.is_fence = true;
        job.storage = torrents_[storage];
        job.void_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_set_file_priority(
        const lt::storage_index_t storage,
        lt::aux::vector<lt::download_priority_t, lt::file_index_t> prio,
        std::function<void(
            lt::storage_error const&,
            lt::aux::vector<lt::download_priority_t, lt::file_index_t>
        )> handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::set_file_priority;
        job.is_fence = true;
        job.storage = torrents_[storage];
        job.file_priorities = std::move(prio);
        job.prio_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void async_clear_piece(
        const lt::storage_index_t storage,
        const lt::piece_index_t index,
        std::function<void(lt::piece_index_t)> handler
    ) override {
        DiskJob job{};
        job.type = DiskJobType::clear_piece;
        job.is_fence = true;
        job.storage = torrents_[storage];
        job.piece = index;
        job.clear_handler = std::move(handler);
        enqueue_job(std::move(job));
    }

    void update_stats_counters(lt::counters&) const override {}

    std::vector<lt::open_file_state> get_status(lt::storage_index_t) const override {
        return {};
    }

    void submit_jobs() override {
        queue_cv_.notify_all();
    }

    void free_disk_buffer(char* buffer) override {
        delete[] buffer;
    }

private:
    void push_ready_locked(DiskJob&& job) {
        if (job.type == DiskJobType::write) {
            write_jobs_.push_back(std::move(job));
        } else {
            urgent_jobs_.push_back(std::move(job));
        }
    }

    void enqueue_job(DiskJob&& job) {
        bool wake = false;
        {
            std::lock_guard lock(queue_mutex_);
            auto* st = job.storage.get();
            if (st == nullptr) {
                return;
            }
            if (job.is_fence) {
                if (!st->fence_active && st->in_flight == 0) {
                    st->fence_active = true;
                    push_ready_locked(std::move(job));
                    wake = true;
                } else {
                    st->fence_active = true;
                    st->deferred_jobs.push_back(std::move(job));
                }
            } else if (st->fence_active || !st->deferred_jobs.empty()) {
                st->deferred_jobs.push_back(std::move(job));
            } else {
                ++st->in_flight;
                push_ready_locked(std::move(job));
                wake = true;
            }
        }
        if (wake) {
            queue_cv_.notify_one();
        }
    }

    void finish_job(const std::shared_ptr<AsyncTorrentStorage>& storage, const bool is_fence) {
        bool wake_all = false;
        {
            std::lock_guard lock(queue_mutex_);
            --active_workers_;
            if (storage) {
                if (!is_fence) {
                    if (storage->in_flight > 0) {
                        --storage->in_flight;
                    }
                    if (storage->in_flight == 0 && storage->fence_active &&
                        !storage->deferred_jobs.empty()) {
                        auto next = std::move(storage->deferred_jobs.front());
                        storage->deferred_jobs.pop_front();
                        push_ready_locked(std::move(next));
                        wake_all = true;
                    }
                } else {
                    if (storage->deferred_jobs.empty()) {
                        storage->fence_active = false;
                    } else if (storage->deferred_jobs.front().is_fence) {
                        auto next = std::move(storage->deferred_jobs.front());
                        storage->deferred_jobs.pop_front();
                        push_ready_locked(std::move(next));
                        wake_all = true;
                    } else {
                        storage->fence_active = false;
                        while (!storage->deferred_jobs.empty() &&
                               !storage->deferred_jobs.front().is_fence) {
                            auto next = std::move(storage->deferred_jobs.front());
                            storage->deferred_jobs.pop_front();
                            ++storage->in_flight;
                            push_ready_locked(std::move(next));
                            wake_all = true;
                        }
                        if (!storage->deferred_jobs.empty()) {
                            storage->fence_active = true;
                        }
                    }
                }
            }
            if (stopping_ && active_workers_ == 0 && urgent_jobs_.empty() && write_jobs_.empty()) {
                wake_all = true;
            }
        }
        if (wake_all) {
            queue_cv_.notify_all();
        }
    }

    void worker_loop() {
        std::vector<char> hash_scratch;
        while (true) {
            DiskJob job{};
            {
                std::unique_lock lock(queue_mutex_);
                queue_cv_.wait(lock, [this] {
                    return !urgent_jobs_.empty() || !write_jobs_.empty() ||
                        (stopping_ && active_workers_ == 0);
                });
                if (!urgent_jobs_.empty()) {
                    job = std::move(urgent_jobs_.front());
                    urgent_jobs_.pop_front();
                    ++active_workers_;
                } else if (!write_jobs_.empty()) {
                    job = std::move(write_jobs_.front());
                    write_jobs_.pop_front();
                    ++active_workers_;
                } else if (stopping_ && active_workers_ == 0) {
                    return;
                } else {
                    continue;
                }
            }
            auto storage = job.storage;
            const bool is_fence = job.is_fence;
            execute_job(job, hash_scratch);
            job = DiskJob{};
            finish_job(storage, is_fence);
        }
    }

    void execute_job(DiskJob& job, std::vector<char>& hash_scratch) {
        switch (job.type) {
        case DiskJobType::read:
            execute_read(job);
            break;
        case DiskJobType::write:
            execute_write(job);
            break;
        case DiskJobType::hash:
            execute_hash(job, hash_scratch);
            break;
        case DiskJobType::hash2:
            execute_hash2(job, hash_scratch);
            break;
        case DiskJobType::move_storage: {
            lt::storage_error ec;
            lt::status_t ret{};
            std::string new_path;
            std::tie(ret, new_path) = job.storage->move_storage(job.path_arg, job.move_flags, ec);
            boost::asio::post(
                ios_,
                [h = std::move(job.move_handler), ret, p = std::move(new_path), ec]() mutable {
                    h(ret, p, ec);
                }
            );
            break;
        }
        case DiskJobType::release_files:
        case DiskJobType::stop_torrent:
            job.storage->release_files();
            if (job.void_handler) {
                boost::asio::post(ios_, std::move(job.void_handler));
            }
            break;
        case DiskJobType::delete_files: {
            lt::storage_error error;
            job.storage->delete_files(job.remove_flags, error);
            boost::asio::post(ios_, [h = std::move(job.write_handler), error] {
                h(error);
            });
            break;
        }
        case DiskJobType::check_files: {
            lt::add_torrent_params empty_rd;
            lt::add_torrent_params const* rd = job.resume_data ? job.resume_data : &empty_rd;
            lt::storage_error error;
            const lt::status_t ret = [&] {
                const auto ret_flag = job.storage->initialize(error);
                if (error) {
                    return lt::status_t::fatal_disk_error | ret_flag;
                }
                const bool verify_success = job.storage->verify_resume_data(*rd, job.links, error);
                if (settings_.get_bool(lt::settings_pack::no_recheck_incomplete_resume)) {
                    return lt::status_t::no_error | ret_flag;
                }
                if (!lt::aux::contains_resume_data(*rd)) {
                    lt::storage_error ignore;
                    return (job.storage->has_any_file(ignore)
                                ? lt::status_t::need_full_check
                                : lt::status_t::no_error) |
                        ret_flag;
                }
                return (verify_success ? lt::status_t::no_error : lt::status_t::need_full_check) |
                    ret_flag;
            }();
            boost::asio::post(ios_, [h = std::move(job.check_handler), ret, error] {
                h(ret, error);
            });
            break;
        }
        case DiskJobType::rename_file: {
            lt::storage_error error;
            job.storage->rename_file(job.file_index, job.path_arg, error);
            boost::asio::post(
                ios_,
                [h = std::move(job.rename_handler),
                 n = std::move(job.path_arg),
                 idx = job.file_index,
                 error]() mutable {
                    h(n, idx, error);
                }
            );
            break;
        }
        case DiskJobType::set_file_priority: {
            lt::storage_error error;
            job.storage->set_file_priority(job.file_priorities, error);
            boost::asio::post(
                ios_,
                [h = std::move(job.prio_handler),
                 p = std::move(job.file_priorities),
                 error]() mutable {
                    h(error, std::move(p));
                }
            );
            break;
        }
        case DiskJobType::clear_piece:
            boost::asio::post(ios_, [h = std::move(job.clear_handler), piece = job.piece] {
                h(piece);
            });
            break;
        }
    }

    void execute_read(DiskJob& job) {
        lt::disk_buffer_holder buffer;
        lt::storage_error error;
        if (job.request.length <= 0) {
            boost::asio::post(
                ios_,
                [h = std::move(job.read_handler), b = std::move(buffer), error]() mutable {
                    h(std::move(b), error);
                }
            );
            return;
        }
        if (job.request.length <= lt::default_block_size) {
            buffer = lt::disk_buffer_holder(
                buffer_pool_,
                buffer_pool_.allocate_buffer("send buffer"),
                lt::default_block_size
            );
        } else {
            char* raw = new (std::nothrow) char[static_cast<std::size_t>(job.request.length)];
            buffer = lt::disk_buffer_holder(*this, raw, raw == nullptr ? 0 : job.request.length);
        }
        if (!buffer) {
            error.ec = lt::errors::no_memory;
            error.operation = lt::operation_t::alloc_cache_piece;
            boost::asio::post(
                ios_,
                [h = std::move(job.read_handler), error]() mutable {
                    h(lt::disk_buffer_holder{}, error);
                }
            );
            return;
        }

        const auto start_time = lt::clock_type::now();
        const lt::span<char> buf{buffer.data(), job.request.length};
        job.storage->read(buf, job.request.piece, job.request.start, error);
        if (!error.ec) {
            const auto elapsed = lt::total_microseconds(lt::clock_type::now() - start_time);
            stats_counters_.inc_stats_counter(lt::counters::num_blocks_read);
            stats_counters_.inc_stats_counter(lt::counters::num_read_ops);
            stats_counters_.inc_stats_counter(lt::counters::disk_read_time, elapsed);
            stats_counters_.inc_stats_counter(lt::counters::disk_job_time, elapsed);
        }
        boost::asio::post(
            ios_,
            [h = std::move(job.read_handler), b = std::move(buffer), error]() mutable {
                h(std::move(b), error);
            }
        );
    }

    void execute_write(DiskJob& job) {
        lt::storage_error error;
        const auto start_time = lt::clock_type::now();
        if (job.request.length > 0) {
            char* data = job.write_buffer ? job.write_buffer.data() : job.large_write_buffer.data();
            const lt::span<char> buf{data, job.request.length};
            job.storage->write(buf, job.request.piece, job.request.start, error);
        }
        // Release the write buffer back to buffer_pool_ before posting completion so
        // throttled disk_observers wake up immediately.
        job.write_buffer.reset();
        job.large_write_buffer.clear();
        if (!error.ec) {
            const auto elapsed = lt::total_microseconds(lt::clock_type::now() - start_time);
            stats_counters_.inc_stats_counter(lt::counters::num_blocks_written);
            stats_counters_.inc_stats_counter(lt::counters::num_write_ops);
            stats_counters_.inc_stats_counter(lt::counters::disk_write_time, elapsed);
            stats_counters_.inc_stats_counter(lt::counters::disk_job_time, elapsed);
        }
        boost::asio::post(ios_, [h = std::move(job.write_handler), error] {
            h(error);
        });
    }

    void execute_hash(DiskJob& job, std::vector<char>& scratch) {
        if (job.aborted) {
            lt::storage_error error;
            error.ec = boost::asio::error::operation_aborted;
            error.operation = lt::operation_t::file_read;
            boost::asio::post(
                ios_,
                [h = std::move(job.hash_handler), piece = job.piece, error] {
                    h(piece, lt::sha1_hash{}, error);
                }
            );
            return;
        }

        const auto start_time = lt::clock_type::now();
        const bool v1 = static_cast<bool>(job.flags & lt::disk_interface::v1_hash);
        const bool v2 = !job.block_hashes.empty();
        auto& st = *job.storage;

        const int piece_size = v1 ? st.files().piece_size(job.piece) : 0;
        const int piece_size2 = v2 ? st.files().piece_size2(job.piece) : 0;
        const int total_bytes = std::max(piece_size, piece_size2);
        const int blocks_in_piece2 = v2 ? st.files().blocks_in_piece2(job.piece) : 0;
        const int total_blocks = (total_bytes + lt::default_block_size - 1) /
            lt::default_block_size;

        lt::hasher ph;
        lt::storage_error error;
        const auto chunk_capacity = static_cast<std::size_t>(
            std::min(std::max(total_bytes, lt::default_block_size), hash_chunk_bytes)
        );
        if (scratch.size() < chunk_capacity) {
            scratch.resize(chunk_capacity);
        }

        int offset = 0;
        int block_index = 0;
        while (offset < total_bytes && !error.ec) {
            const int chunk_len = std::min(total_bytes - offset, static_cast<int>(chunk_capacity));
            const lt::span<char> buf{scratch.data(), chunk_len};
            const int ret = st.read(buf, job.piece, offset, error);
            if (ret <= 0) {
                break;
            }
            if (v1 && offset < piece_size) {
                const int v1_len = std::min(ret, piece_size - offset);
                ph.update(buf.first(v1_len));
            }
            if (v2) {
                int local = 0;
                while (local < ret && block_index < blocks_in_piece2 &&
                       offset + local < piece_size2) {
                    const int v2_len = std::min(
                        lt::default_block_size,
                        std::min(ret - local, piece_size2 - (offset + local))
                    );
                    job.block_hashes[block_index] = lt::hasher256(
                        buf.subspan(local, v2_len)
                    ).final();
                    local += lt::default_block_size;
                    ++block_index;
                }
            }
            offset += ret;
            if (ret < chunk_len) {
                break;
            }
        }

        const lt::sha1_hash hash = v1 ? ph.final() : lt::sha1_hash{};
        if (st.piece_files) {
            st.close_handle_for_path(lt::nuvio_piece_path(st.save_path, job.piece));
        }

        if (!error.ec) {
            const auto elapsed = lt::total_microseconds(lt::clock_type::now() - start_time);
            stats_counters_.inc_stats_counter(lt::counters::num_read_back, total_blocks);
            stats_counters_.inc_stats_counter(lt::counters::num_blocks_read, total_blocks);
            stats_counters_.inc_stats_counter(lt::counters::num_read_ops, 1);
            stats_counters_.inc_stats_counter(lt::counters::disk_hash_time, elapsed);
            stats_counters_.inc_stats_counter(lt::counters::disk_job_time, elapsed);
        }

        boost::asio::post(
            ios_,
            [h = std::move(job.hash_handler), piece = job.piece, hash, error] {
                h(piece, hash, error);
            }
        );
    }

    void execute_hash2(DiskJob& job, std::vector<char>& scratch) {
        const auto start_time = lt::clock_type::now();
        auto& st = *job.storage;
        const int piece_size = st.files().piece_size2(job.piece);
        const int len = std::min(lt::default_block_size, std::max(piece_size - job.offset, 0));
        if (scratch.size() < static_cast<std::size_t>(lt::default_block_size)) {
            scratch.resize(static_cast<std::size_t>(lt::default_block_size));
        }
        lt::hasher256 ph;
        lt::storage_error error;
        if (len > 0) {
            const lt::span<char> buf{scratch.data(), len};
            const int ret = st.read(buf, job.piece, job.offset, error);
            if (ret > 0) {
                ph.update(buf.first(ret));
            }
        }
        const lt::sha256_hash hash = ph.final();
        if (!error.ec) {
            const auto elapsed = lt::total_microseconds(lt::clock_type::now() - start_time);
            stats_counters_.inc_stats_counter(lt::counters::num_read_back);
            stats_counters_.inc_stats_counter(lt::counters::num_blocks_read);
            stats_counters_.inc_stats_counter(lt::counters::num_read_ops);
            stats_counters_.inc_stats_counter(lt::counters::disk_hash_time, elapsed);
            stats_counters_.inc_stats_counter(lt::counters::disk_job_time, elapsed);
        }
        boost::asio::post(
            ios_,
            [h = std::move(job.hash2_handler), piece = job.piece, hash, error] {
                h(piece, hash, error);
            }
        );
    }

    lt::aux::vector<std::shared_ptr<AsyncTorrentStorage>, lt::storage_index_t> torrents_;
    lt::aux::storage_free_list free_slots_;
    lt::settings_interface const& settings_;
    lt::aux::disk_buffer_pool buffer_pool_;
    lt::counters& stats_counters_;
    lt::io_context& ios_;
    const bool piece_files_;

    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::deque<DiskJob> urgent_jobs_;
    std::deque<DiskJob> write_jobs_;
    std::size_t active_workers_ = 0;
    bool aborted_ = false;
    bool stopping_ = false;
    std::vector<std::thread> workers_;
};

}

DiskIoConstructor async_disk_io_constructor(const bool piece_files) {
    return [piece_files](
               lt::io_context& context,
               lt::settings_interface const& settings,
               lt::counters& stats
           ) -> std::unique_ptr<lt::disk_interface> {
        return std::make_unique<AsyncDiskIo>(context, settings, stats, piece_files);
    };
}

}
