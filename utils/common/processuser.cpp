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

#include <errno.h>
#include <pwd.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <iostream>

#include "mcsconfig.h"
#include "processuser.h"

using namespace std;

namespace utils
{

bool runsAsDefaultUser()
{
  struct passwd pwd;
  struct passwd* result = nullptr;
  char buf[1024];

  int rc = getpwnam_r(DEFAULT_USER, &pwd, buf, sizeof(buf), &result);
  if (rc != 0)
  {
    cerr << "getpwnam_r(\"" << DEFAULT_USER << "\") failed: " << strerror(rc) << endl;
  }

  if (rc != 0 || result == nullptr)
  {
    return false;
  }

  return result->pw_uid == geteuid();
}

void addNoCheckUserOption(boost::program_options::options_description& desc)
{
  desc.add_options()("no-check-user", "Run even if not the " DEFAULT_USER " user.");
}

void requireDefaultUser(bool noCheckUser, const char* program)
{
  if (noCheckUser || runsAsDefaultUser())
    return;

  cerr << program << ": must be run as user '" << DEFAULT_USER << "' (effective uid " << geteuid()
       << "). Running it as anyone else can leave BRM shared memory segments that " << DEFAULT_USER
       << " cannot replace. Pass --no-check-user to run it anyway." << endl;
  exit(1);
}

}  // namespace utils
