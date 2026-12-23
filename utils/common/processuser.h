/* Copyright (C) 2026 MariaDB Corporation

   This program is free software; you can redistribute it and/or
   modify it under the terms of the GNU General Public License
   as published by the Free Software Foundation; version 2 of
   the License.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston,
   MA 02110-1301, USA. */
#pragma once

#include <boost/program_options/options_description.hpp>

namespace utils
{
// True when the calling process' effective uid is that of DEFAULT_USER (mysql).
// False if it is anyone else, or if DEFAULT_USER does not exist on this host.
bool runsAsDefaultUser();

// The tools that attach to BRM shared memory create it when it is missing, and
// whoever runs them first owns the segments: one owned by anyone but
// DEFAULT_USER cannot be replaced by the services. Such a tool declares
// --no-check-user with addNoCheckUserOption(), parses its command line, handles
// --help, and then calls requireDefaultUser(), which prints an error and exits
// with status 1 unless the process runs as DEFAULT_USER or the option was given.
void addNoCheckUserOption(boost::program_options::options_description& desc);
void requireDefaultUser(bool noCheckUser, const char* program);
}  // namespace utils
