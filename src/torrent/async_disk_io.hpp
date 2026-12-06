#ifndef NUVIO_ENGINE_ASYNC_DISK_IO_HPP
#define NUVIO_ENGINE_ASYNC_DISK_IO_HPP

#include "torrent/memory_disk_io.hpp"

namespace nuvio::torrent {

[[nodiscard]] DiskIoConstructor async_disk_io_constructor(bool piece_files);

}

#endif
