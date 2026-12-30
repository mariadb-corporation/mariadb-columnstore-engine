local events = ["pull_request", "cron"];


local current_branch = "stable-23.10";

local servers = {
  [current_branch]: ["10.6-enterprise"],
};

local servers_main_support = {
  [current_branch]: ["11.4-enterprise", "11.8-enterprise"],
};

local servers_frontier_dev = {
  [current_branch]: ["12.3-enterprise"],
};


local platforms = {
  [current_branch]: ["rockylinux:8", "rockylinux:9", "rockylinux:10", "debian:12", "ubuntu:22.04", "ubuntu:24.04"],
};

local servers_main_support_platforms = {
  [current_branch]: ["rockylinux:9", "debian:13", "ubuntu:24.04"],
};

local servers_frontier_dev_platforms = {
  [current_branch]:  servers_main_support_platforms[current_branch] + ["ubuntu:22.04", "ubuntu:26.04"],
};

//local archs = ["amd64", "arm64"];
local archs = ["amd64"];

local builddir = "verylongdirnameforverystrangecpackbehavior";

local get_build_command(command) = "bash /mdb/" + builddir + "/storage/columnstore/columnstore/build/" + command + " ";

local clang(version) = [
  get_build_command("install_clang_deb.sh " + version),
  get_build_command("update-clang-version.sh " + version + " 100"),
  get_build_command("install_libc++.sh " + version),
  "export CC=/usr/bin/clang",
  "export CXX=/usr/bin/clang++",
];

local customEnvCommandsMap = {
  "clang-20": clang("20"),
};

local customEnvCommands(envkey, builddir) =
  (if (std.objectHas(customEnvCommandsMap, envkey))
   then customEnvCommandsMap[envkey] else []);


local customBootstrapParamsForExisitingPipelines(envkey) =
  // errorprone if we pass --custom-cmake-flags twice, the last one will win
  local customBootstrapMap = {
    //'ubuntu:24.04': "--custom-cmake-flags '-DCOLUMNSTORE_ASAN_FOR_UNITTESTS=YES'",
  };
  (if (std.objectHas(customBootstrapMap, envkey))
   then customBootstrapMap[envkey] else "");

// 'Regr' variants are the regression half of the split sanitizer stages.
// Distinct keys give them their own result path, so the two halves
// publish/install independently.
local customBootstrapParamsForAdditionalPipelinesMap = {
  ASan: "--asan",
  ASanRegr: "--asan",
  TSAN: "--tsan",
  UBSan: "--ubsan",
  UBSanRegr: "--ubsan",
  MSan: "--msan",
  libcpp: "--libcpp --skip-unit-tests",
  "gcc-toolset": "--gcc-toolset-for-rocky-8",
};

local customBuildFlags(buildKey) =
  (if (std.objectHas(customBootstrapParamsForAdditionalPipelinesMap, buildKey))
   then customBootstrapParamsForAdditionalPipelinesMap[buildKey] else "");

local any_branch = "**";

local default_upgrade_versions = ["10.6.15-10", "10.6.24-20"];
local default_arch_versions = {
  arm64: default_upgrade_versions,
  amd64: default_upgrade_versions,
};

local upgrade_test_lists = {
  rockylinux8: default_arch_versions,
  rockylinux9: default_arch_versions,
  rockylinux10: default_arch_versions,
  debian12: default_arch_versions,
  debian13: default_arch_versions,
  "ubuntu22.04": default_arch_versions,
  "ubuntu24.04": default_arch_versions,
  "ubuntu26.04": default_arch_versions,
};

// Normalise signal-killed exits (≥128) to 1 so Drone records status=`failure`
// instead of status=`killed`; `failure: ignore` then suppresses pipeline failure
// while the step itself remains red (visible in the UI).
local normaliseKilledExit = " || { ec=$$?; [ $$ec -ge 128 ] && exit 1; exit $$ec; }";

// Per-step hard time limits (seconds). A hung command then fails red with its
// logs still collected by the corresponding *log step, instead of stalling
// the stage until Drone's 8h limit kills it with no diagnostics.
local prepare_step_timeout = "1800";  // 30m; package installs normally ~10m
local smoke_step_timeout = "1800";  // 30m; normally minutes
local mtr_step_timeout = "18000";  // 5h; ASan full suite runs ~4h sometimes
local cmapi_step_timeout = "3600";  // 1h; ~15m under ASan
local upgrade_step_timeout = "3600";  // 1h; normally minutes
local regression_step_timeout = "10800";  // 3h per regression test: slow for sanitizer builds

local make_clickable_link(link) = "echo -e '\\e]8;;" + link + "\\e\\\\" + link + "\\e]8;;\\e\\\\'";
local echo_running_on = [
  "echo running on ${DRONE_STAGE_MACHINE}",
  make_clickable_link("https://us-east-1.console.aws.amazon.com/ec2/home?region=us-east-1#Instances:search=:${DRONE_STAGE_MACHINE};v=3;$case=tags:true%5C,client:false;$regex=tags:false%5C,client:false;sort=desc:launchTime"),
];

// testSet selects which test groups the pipeline runs:
//   "all"        - everything (the default)
//   "mtr"        - everything except regression chain
//   "regression" - only the regression chain
// Used to split sanitizer pipelines in two so each half fits the 8h limit.
// Defaults to ["test400.sh"] so the known-flaky survivability test is tolerated EVERYWHERE;
// pipelines can pass their own list to also tolerate e.g. "cmapi test"/"upgrade" (sanitizers).
local Pipeline(branch, platform, event, arch="amd64", server="10.6-enterprise", customBootstrapParamsKey="", customBuildEnvCommandsMapKey="", ignoreFailureStepList=["test400.sh"], testSet="all") = {
  local pkg_format = if (std.split(platform, ":")[0] == "rockylinux") then "rpm" else "deb",
  local img = if (platform == "rockylinux:8") then platform else "detravi/" + std.strReplace(platform, "/", "-"),
  local branch_ref = if (branch == any_branch) then current_branch else branch,

  local branchp = if (branch == "**") then "" else branch + "/",
  local brancht = if (branch == "**") then "" else branch + "-",
  local platformKey = std.strReplace(std.strReplace(platform, ":", ""), "/", "-"),
  local result = platformKey +
                 (if customBuildEnvCommandsMapKey != "" then "_" + customBuildEnvCommandsMapKey else "") +
                 (if customBootstrapParamsKey != "" then "_" + customBootstrapParamsKey else ""),

  local packages_url = "https://cspkg.s3.amazonaws.com/" + branchp + event + "/${DRONE_BUILD_NUMBER}/" + server,
  local publish_pkg_url = "https://cspkg.s3.amazonaws.com/index.html?prefix=" + branchp + event + "/${DRONE_BUILD_NUMBER}/" + server + "/" + arch + "/" + result + "/",
  local repo_pkg_url_no_res = "https://cspkg.s3.amazonaws.com/" + branchp + event + "/${DRONE_BUILD_NUMBER}/" + server + "/" + arch + "/",

  local container_tags = if (event == "cron") then [brancht + std.strReplace(event, "_", "-") + "${DRONE_BUILD_NUMBER}", brancht] else [brancht + std.strReplace(event, "_", "-") + "${DRONE_BUILD_NUMBER}"],
  local container_version = branchp + event + "/${DRONE_BUILD_NUMBER}/" + server + "/" + arch,

  local server_remote = if (std.endsWith(server, "enterprise")) then "https://github.com/mariadb-corporation/MariaDBEnterprise" else "https://github.com/MariaDB/server",

  local pipeline = self,

  publish(step_prefix="pkg", eventp=event + "/${DRONE_BUILD_NUMBER}"):: {
    name: "publish " + step_prefix,
    depends_on: [std.strReplace(step_prefix, " latest", ""), "createrepo"],
    image: "amazon/aws-cli:2.22.30",
    volumes: [pipeline._volumes.mdb],
    when: {
      status: ["success", "failure"],
    },
    environment: {
      AWS_ACCESS_KEY_ID: {
        from_secret: "aws_access_key_id",
      },
      AWS_SECRET_ACCESS_KEY: {
        from_secret: "aws_secret_access_key",
      },
      AWS_REGION: "us-east-1",
      AWS_DEFAULT_REGION: "us-east-1",
    },
    commands: [
      "sleep 10",
      "ls -lR " + result,

      //clean old versions of .deb/.rpm files
      "source /mdb/" + builddir + "/storage/columnstore/columnstore/VERSION && " +
      "CURRENT_VERSION=${COLUMNSTORE_VERSION_MAJOR}.${COLUMNSTORE_VERSION_MINOR}.${COLUMNSTORE_VERSION_PATCH} && " +
      "aws s3 rm s3://cspkg/" + branchp + eventp + "/" + server + "/" + arch + "/" + result + "/ " +
      "--recursive " +
      '--exclude "*" ' +
      // include only debs/rpms with columnstore in names
      '--include "*columnstore*.deb" ' +
      '--include "*columnstore*.rpm" ' +
      // but do not delete the ones matching CURRENT_VERSION
      '--exclude "*${CURRENT_VERSION}*.deb" ' +
      '--exclude "*${CURRENT_VERSION}*.rpm" ' +
      "--only-show-errors",

      "aws s3 sync " + result + "/" + " s3://cspkg/" + branchp + eventp + "/" + server + "/" + arch + "/" + result + " --only-show-errors",
      'echo "Data uploaded to: ' + publish_pkg_url + '"',
      make_clickable_link(publish_pkg_url),
    ],
  },

  local regression_tests = if (event == "cron") then [
    "test000.sh",
    "test001.sh",
    "test005.sh",
    "test006.sh",
    "test007.sh",
    "test008.sh",
    "test009.sh",
    "test010.sh",
    "test011.sh",
    "test012.sh",
    "test013.sh",
    "test014.sh",
    "test023.sh",
    "test201.sh",
    "test202.sh",
    "test203.sh",
    "test204.sh",
    "test210.sh",
    "test211.sh",
    "test212.sh",
    //  "test222.sh", FIXME: restore the test
    "test297.sh",
    "test299.sh",
    "test400.sh",
    "test500.sh",
  ] else [
    "test000.sh",
    "test001.sh",
  ],

  local mdb_server_versions = upgrade_test_lists[platformKey][arch],

  local indexes(arr) = std.range(0, std.length(arr) - 1),

  local execInnerDocker(command, containerName, flags="") =
    "docker exec " + flags + " -t " + containerName + " " + command,

  local getContainerName(stepname) = stepname + "$${DRONE_BUILD_NUMBER}",

  local prepareTestContainer(containerName, result, do_setup, do_install, do_install_builddeps) =
    'sh -c "apk add bash && timeout ' + prepare_step_timeout + " " + get_build_command("prepare_test_container.sh") +
    " --container-name " + containerName +
    " --docker-image " + img +
    " --result-path " + result +
    " --packages-url " + packages_url +
    " --do-setup " + std.toString(do_setup) +
    " --do-install " + std.toString(do_install) +
    " --do-install-builddeps " + std.toString(do_install_builddeps) +
    (if result == "ubuntu24.04_clang-20_libcpp" then " --install-libcpp " else "") +
    '"',

  local reportTestStage(containerName, result, stage) =
    'sh -c "apk add bash && ' + get_build_command("report_test_stage.sh") +
    " --container-name " + containerName +
    " --result-path " + result +
    " --stage " + stage + '"',


  _volumes:: {
    mdb: {
      name: "mdb",
      path: "/mdb",
    },
    docker: {
      name: "docker",
      path: "/var/run/docker.sock",
    },
  },
  smoke:: {
    name: "smoke",
    depends_on: ["publish pkg"],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.mdb, pipeline._volumes.docker],
    commands: [
      prepareTestContainer(getContainerName("smoke"), result, true, true, true),
      "timeout " + smoke_step_timeout + " " +
      get_build_command("run_smoke.sh") +
      " --container-name " + getContainerName("smoke") +
      (if std.member(ignoreFailureStepList, "smoke") then normaliseKilledExit else ""),
    ],
    [if (std.member(ignoreFailureStepList, "smoke")) then "failure"]: "ignore",
  },
  smokelog:: {
    name: "smokelog",
    depends_on: ["smoke"],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    commands: [
      reportTestStage(getContainerName("smoke"), result, "smoke"),
    ],
    when: {
      status: ["success", "failure"],
    },
    [if (std.member(ignoreFailureStepList, "smoke")) then "failure"]: "ignore",
  },
  upgrade(version):: {
    name: "upgrade-test from " + version,
    depends_on: ["publish pkg", "publish cmapi build"],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    environment: {
      UPGRADE_TOKEN: {
        from_secret: "es_token",
      }
    },
    commands: [
      prepareTestContainer(getContainerName("upgrade") + version, result, false, false, false),

      "timeout " + upgrade_step_timeout + " " +
      execInnerDocker(
        'bash -c "./upgrade_setup_' + pkg_format + ".sh "
        + version + " "
        + result + " "
        + arch + " "
        + repo_pkg_url_no_res
        + ' $${UPGRADE_TOKEN} ' + server + '"',
        getContainerName("upgrade") + version
      ) + (if std.member(ignoreFailureStepList, "upgrade") then normaliseKilledExit else ""),
    ],
    [if (std.member(ignoreFailureStepList, "upgrade")) then "failure"]: "ignore",
  },
  upgradelog(version):: {
    name: "upgradelog-" + version,
    depends_on: ["upgrade-test from " + version],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    commands: [
      reportTestStage(
        getContainerName("upgrade") + version,
        result,
        "upgrade_" + version
      ),
    ],
    when: {
      status: ["success", "failure"],
    },
    [if (std.member(ignoreFailureStepList, "upgrade")) then "failure"]: "ignore",
  },
  mtr:: {
    name: "mtr",
    depends_on: ["smoke"],
    image: "docker:git",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    environment: {
      MTR_FULL_SUITE: "${MTR_FULL_SUITE:-false}",
    },
    commands: [
      prepareTestContainer(getContainerName("mtr"), result, true, true, true),

      "apk add bash && " +
      "timeout " + mtr_step_timeout + " " +
      get_build_command("run_mtr.sh") +
      " --container-name " + getContainerName("mtr") +
      " --distro " + platform +
      " --run-as-extern" +
      " --triggering-event " + event +
      " --full-mtr $${MTR_FULL_SUITE}" +
      (if std.endsWith(result, "ASan") then " --run-as-extern" else "") +
      (if std.member(ignoreFailureStepList, "mtr") then normaliseKilledExit else ""),
    ],
    [if (std.member(ignoreFailureStepList, "mtr")) then "failure"]: "ignore",

  },
  mtrlog:: {
    name: "mtrlog",
    depends_on: ["mtr"],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    commands: [
      reportTestStage(getContainerName("mtr"), result, "mtr"),
    ],
    when: {
      status: ["success", "failure"],
    },
    [if (std.member(ignoreFailureStepList, "mtr")) then "failure"]: "ignore",

  },
  regression(name, depends_on,):: {
    name: name,
    depends_on: depends_on,
    image: "docker:git",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    when: {
      status: ["success", "failure"],
    },
    [if (std.member(ignoreFailureStepList, name) || std.member(ignoreFailureStepList, "regression")) then "failure"]: "ignore",
    environment: {
      REGRESSION_TIMEOUT: {
        from_secret: "regression_timeout",
      },
      REGRESSION_BRANCH_REF: "${DRONE_SOURCE_BRANCH}",
      REGRESSION_REF_AUX: branch_ref,
    },
    commands: [
      prepareTestContainer(getContainerName("regression"), result, true, true, true),

      // REGRESSION_REF can be empty if there is no appropriate branch in regression repository.
      // if REGRESSION_REF is empty, try to see whether regression repository has a branch named as one we PR.
      'export REGRESSION_REF=$${REGRESSION_REF:-$$(git ls-remote https://github.com/mariadb-corporation/mariadb-columnstore-regression-test --h --sort origin "refs/heads/$$REGRESSION_BRANCH_REF" | sed "s#.*refs/heads/##")}',
      "export REGRESSION_REF=$${REGRESSION_REF:-$$REGRESSION_REF_AUX}",
      'echo "$$REGRESSION_REF"',

      "apk add bash && " +
      "timeout " + regression_step_timeout + " " +
      get_build_command("run_regression.sh") +
      " --container-name " + getContainerName("regression") +
      " --test-name " + name +
      (if std.member(ignoreFailureStepList, name) || std.member(ignoreFailureStepList, "regression") then " --ignore-cores" else "") +
      " --distro " + platform +
      " --regression-branch $$REGRESSION_REF" +
      " --regression-timeout $${REGRESSION_TIMEOUT}" +
      (if std.member(ignoreFailureStepList, name) || std.member(ignoreFailureStepList, "regression") then normaliseKilledExit else ""),
    ],

  },
  regressionlog:: {
    name: "regressionlog",
    depends_on: [regression_tests[std.length(regression_tests) - 1]],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    commands: [
      reportTestStage(getContainerName("regression"), result, "regression"),
    ],
    when: {
      status: ["success", "failure"],
    },
    [if (std.member(ignoreFailureStepList, "regression")) then "failure"]: "ignore",

  },
  dockerfile:: {
    name: "dockerfile",
    depends_on: ["publish pkg", "publish cmapi build"],
    image: "alpine/git:2.49.0",
    volumes: [pipeline._volumes.mdb],
    environment: {
      DRONE_SOURCE_BRANCH: "${DRONE_SOURCE_BRANCH}",
    },
    commands: [
      "apk add bash && " +
      get_build_command("clone_docker_repo.sh"),
    ],
  },
  dockerhub:: {
    name: "dockerhub",
    depends_on: ["dockerfile"],
    image: "plugins/docker",
    environment: {
      VERSION: container_version,
      MCS_REPO: "columnstore",
      DEV: "true",
      // branchp has slash if not empty
      MCS_BASEURL: "https://cspkg.s3.amazonaws.com/" + branchp + event + "/${DRONE_BUILD_NUMBER}/" + server + "/" + arch + "/" + result + "/",
      CMAPI_REPO: "cmapi",
      CMAPI_BASEURL: "https://cspkg.s3.amazonaws.com/" + branchp + event + "/${DRONE_BUILD_NUMBER}/" + server + "/" + arch + "/" + result + "/",
    },
    settings: {
      repo: "mariadb/enterprise-columnstore-dev",
      context: "docker",
      dockerfile: "docker/Dockerfile",
      build_args_from_env: ["VERSION", "MCS_REPO", "MCS_BASEURL", "CMAPI_REPO", "CMAPI_BASEURL", "DEV"],
      tags: container_tags,
      username: {
        from_secret: "dockerhub_user",
      },
      password: {
        from_secret: "dockerhub_password",
      },
    },
  },
  cmapitest:: {
    name: "cmapi test",
    depends_on: ["publish cmapi build"],
    image: "docker:git",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    environment: {
      PYTHONPATH: "/usr/share/columnstore/cmapi/deps",
    },
    commands: [
      prepareTestContainer(getContainerName("cmapi"), result, true, true, true),
      "apk add bash && " +
      "timeout " + cmapi_step_timeout + " " +
      get_build_command("run_cmapi_test.sh") +
      " --container-name " + getContainerName("cmapi") +
      " --pkg-format " + pkg_format +
      (if std.member(ignoreFailureStepList, "cmapi test") then normaliseKilledExit else ""),
    ],
    [if (std.member(ignoreFailureStepList, "cmapi test")) then "failure"]: "ignore",
  },
  cmapilog:: {
    name: "cmapilog",
    depends_on: ["cmapi test"],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    commands: [
      reportTestStage(getContainerName("cmapi"), result, "cmapi"),
    ],
    when: {
      status: ["success", "failure"],
    },
    [if (std.member(ignoreFailureStepList, "cmapi test")) then "failure"]: "ignore",
  },
  mcs_cli_docs_check:: {
    name: "mcs cli docs check",
    depends_on: ["publish cmapi build"],
    image: "docker:git",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    commands: [
      prepareTestContainer(getContainerName("cmapi-docs"), result, true, true, true),
      "apk add bash && " +
      get_build_command("check_mcs_cli_docs.sh") +
      " --container-name " + getContainerName("cmapi-docs"),
    ],
  },
  multi_node_mtr:: {
    name: "mtr",
    depends_on: ["dockerhub"],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    environment: {
      DOCKER_LOGIN: {
        from_secret: "dockerhub_user",
      },
      DOCKER_PASSWORD: {
        from_secret: "dockerhub_password",
      },
      MCS_IMAGE_NAME: "mariadb/enterprise-columnstore-dev:" + container_tags[0],
    },
    commands: [
      "apk add bash && " +
      "timeout " + mtr_step_timeout + " " +
      get_build_command("run_multi_node_mtr.sh") +
      " --columnstore-image-name $${MCS_IMAGE_NAME} " +
      " --distro " + platform,
    ],
  },

  multinode_mtrlog:: {
    name: "multinode-mtrlog",
    depends_on: ["mtr"],
    image: "docker:28.2.2",
    volumes: [pipeline._volumes.docker, pipeline._volumes.mdb],
    when: {
      status: ["success", "failure"],
    },
    commands: [
      "apk add bash",
      "mkdir -p /drone/src/" + result + "/mtr-multinode/mcs1 /drone/src/" + result + "/mtr-multinode/mcs2 /drone/src/" + result + "/mtr-multinode/mcs3",
      "docker cp mcs1:/var/log/mariadb/columnstore/cmapi_server.log /drone/src/" + result + "/mtr-multinode/mcs1/ 2>/dev/null || true",
      "docker cp mcs1:/var/log/mariadb/columnstore/debug.log /drone/src/" + result + "/mtr-multinode/mcs1/ 2>/dev/null || true",
      "docker cp mcs1:/var/log/audit/audit.log /drone/src/" + result + "/mtr-multinode/mcs1/ 2>/dev/null || true",
      "docker exec -t mcs1 journalctl -u mariadb --no-pager > /drone/src/" + result + "/mtr-multinode/mcs1/journalctl_mariadb.log 2>&1 || true",
      "docker exec -t mcs1 ls -la /var/log/audit/ || true",
      "docker cp mcs2:/var/log/mariadb/columnstore/cmapi_server.log /drone/src/" + result + "/mtr-multinode/mcs2/ 2>/dev/null || true",
      "docker cp mcs2:/var/log/mariadb/columnstore/debug.log /drone/src/" + result + "/mtr-multinode/mcs2/ 2>/dev/null || true",
      "docker cp mcs2:/var/log/audit/audit.log /drone/src/" + result + "/mtr-multinode/mcs2/ 2>/dev/null || true",
      "docker exec -t mcs2 journalctl -u mariadb --no-pager > /drone/src/" + result + "/mtr-multinode/mcs2/journalctl_mariadb.log 2>&1 || true",
      "docker cp mcs3:/var/log/mariadb/columnstore/cmapi_server.log /drone/src/" + result + "/mtr-multinode/mcs3/ 2>/dev/null || true",
      "docker cp mcs3:/var/log/mariadb/columnstore/debug.log /drone/src/" + result + "/mtr-multinode/mcs3/ 2>/dev/null || true",
      "docker cp mcs3:/var/log/audit/audit.log /drone/src/" + result + "/mtr-multinode/mcs3/ 2>/dev/null || true",
      "docker exec -t mcs3 journalctl -u mariadb --no-pager > /drone/src/" + result + "/mtr-multinode/mcs3/journalctl_mariadb.log 2>&1 || true",
      "docker cp mcs1:/usr/share/mysql-test/var/log /drone/src/" + result + "/mtr-multinode/mcs1/mtr-logs 2>/dev/null || true",
      "ls -lR /drone/src/" + result + "/mtr-multinode",
    ],
  },

  // --- test step groups --------------------------------------------------
  local smoke_steps = [pipeline.smoke, pipeline.smokelog, pipeline.publish("smokelog")],
  local cmapi_steps = [pipeline.cmapitest, pipeline.cmapilog, pipeline.publish("cmapilog")],
  local docs_check_steps =
    if (platform == "rockylinux:9" && arch == "amd64" && server == "10.6-enterprise")
    then [pipeline.mcs_cli_docs_check] else [],
  local mtr_steps =
    if (platform == "rockylinux:8" && arch == "amd64" && customBootstrapParamsKey == "gcc-toolset")
    then [pipeline.dockerfile, pipeline.dockerhub, pipeline.multi_node_mtr, pipeline.multinode_mtrlog, pipeline.publish("multinode-mtrlog")]
    else [pipeline.mtr, pipeline.mtrlog, pipeline.publish("mtrlog")],
  // The regression chain is serial: the first test waits for the given
  // dependencies, every other test waits for the previous one.
  local regression_steps(first_depends_on) =
    [pipeline.regression(regression_tests[i], if (i == 0) then first_depends_on else [regression_tests[i - 1]]) for i in indexes(regression_tests)] +
    [pipeline.regressionlog] +
    [pipeline.publish("regressionlog")],

  local upgrade_steps = std.flattenArrays([
    local v = mdb_server_versions[i];
    local upgrade = pipeline.upgrade(v) + (
        if i == 0 then {}
        else { depends_on: ["publish-upgradelog-" + mdb_server_versions[i - 1]] }
    );
    local upgradelog = pipeline.upgradelog(v) + {
        when: { status: ["success", "failure"] },
    };
    local publish = pipeline.publish("upgradelog") + {
        name: "publish-upgradelog-" + v,
        depends_on: [upgradelog.name],
        when: { status: ["success", "failure"] },
    };
    [upgrade, upgradelog, publish]
    for i in std.range(0, std.length(mdb_server_versions) - 1)
  ]),
  local publish_latest_steps(anchor) =
    if (event == "cron") then [pipeline.publish(anchor + " latest", "latest")] else [],

  local regression_published_pkgs_prereqs = ["publish pkg", "publish cmapi build"],

  // What each testSet value runs. In "all" the
  // regression chain additionally waits for mtr, serializing the two heavy
  // test groups; in "regression" there is no mtr step to wait for.
  local test_steps_by_set = {
    all: smoke_steps + cmapi_steps + docs_check_steps + mtr_steps + regression_steps(["mtr"] + regression_published_pkgs_prereqs) + upgrade_steps + publish_latest_steps("regressionlog"),
    mtr: smoke_steps + cmapi_steps + docs_check_steps + mtr_steps + upgrade_steps + publish_latest_steps("mtrlog"),
    regression: regression_steps(regression_published_pkgs_prereqs) + publish_latest_steps("regressionlog"),
  },

  kind: "pipeline",
  type: "docker",
  name: std.join(" ", [branch, platform, event, arch, server, customBootstrapParamsKey, customBuildEnvCommandsMapKey]),
  platform: { arch: arch },
  clone: { depth: 10 },
  steps: [
           {
             name: "submodules",
             image: "alpine/git:2.49.0",
             commands: [
               "git submodule update --init --recursive",
               "git config cmake.update-submodules no",
               "git rev-parse --abbrev-ref HEAD && git rev-parse HEAD",
             ],
           },
           {
             name: "clone-mdb",
             image: "alpine/git:2.49.0",
             volumes: [pipeline._volumes.mdb],
             environment: {
               SERVER_REF: "${SERVER_REF:-" + server + "}",
               SERVER_REMOTE: "${SERVER_REMOTE:-" + server_remote + "}",
               SERVER_SHA: "${SERVER_SHA:-" + server + "}",
             },
             commands: echo_running_on +
                       [
                         "echo $$SERVER_REF",
                         "echo $$SERVER_REMOTE",
                         "mkdir -p /mdb/" + builddir + " && cd /mdb/" + builddir,
                         'git config --global url."https://github.com/".insteadOf git@github.com:',
                         'git -c submodule."storage/rocksdb/rocksdb".update=none -c submodule."wsrep-lib".update=none -c submodule."storage/columnstore/columnstore".update=none clone --recurse-submodules --depth 200 --branch $$SERVER_REF $$SERVER_REMOTE .',
                         "git reset --hard $$SERVER_SHA",
                         "git rev-parse --abbrev-ref HEAD && git rev-parse HEAD",
                         "git config cmake.update-submodules no",
                         "rm -rf storage/columnstore/columnstore",
                         "cp -r /drone/src /mdb/" + builddir + "/storage/columnstore/columnstore",
                       ],
           },
           {
             name: "build",
             depends_on: ["clone-mdb"],
             image: img,
             volumes: [pipeline._volumes.mdb],
             environment: {
               DEBIAN_FRONTEND: "noninteractive",
               AWS_ACCESS_KEY_ID: {
                 from_secret: "aws_access_key_id",
               },
               AWS_SECRET_ACCESS_KEY: {
                 from_secret: "aws_secret_access_key",
               },
               AWS_REGION: "us-east-1",
               AWS_DEFAULT_REGION: "us-east-1",
               SCCACHE_BUCKET: "cs-sccache",
               SCCACHE_REGION: "us-east-1",
               SCCACHE_S3_USE_SSL: "true",
               SCCACHE_S3_KEY_PREFIX: result + branch + server + arch,
             },

             // errorprone if we pass --custom-cmake-flags twice, the last one will win
             commands: [
                         "mkdir /mdb/" + builddir + "/" + result,
                       ]
                       + customEnvCommands(customBuildEnvCommandsMapKey, builddir) +
                       [
                         'bash -c "set -o pipefail && ' +
                         get_build_command("bootstrap_mcs.sh") +
                         "--build-type RelWithDebInfo " +
                         "--distro " + platform + " " +
                         "--build-packages --install-deps --sccache " +
                         "--build-path " + "/mdb/" + builddir + "/builddir " +
                         " " + customBootstrapParamsForExisitingPipelines(platform) +
                         " " + customBuildFlags(customBootstrapParamsKey) +
                         " 2>&1 | " + get_build_command("ansi2txt.sh") +
                         "/mdb/" + builddir + "/" + result + '/build.log "',
                       ],
           },
           {
             name: "cmapi build",
             depends_on: ["clone-mdb"],
             image: img,
             volumes: [pipeline._volumes.mdb],
             environment: {
               DEBIAN_FRONTEND: "noninteractive",
             },
             commands: [
               get_build_command("build_cmapi.sh") + " --distro " + platform,
             ],
           },
           {
             name: "cmapi sbom",
             depends_on: ["cmapi build"],
             image: img,
             volumes: [pipeline._volumes.mdb],
             environment: {
               DEBIAN_FRONTEND: "noninteractive",
             },
             commands: [
               get_build_command("generate_cmapi_sbom.sh") + " --distro " + platform,
             ],
           },
           {
             name: "createrepo",
             depends_on: ["build", "cmapi build", "cmapi sbom"],
             image: img,
             when: {
               status: ["success", "failure"],
             },
             volumes: [pipeline._volumes.mdb],
             commands: [
               get_build_command("createrepo.sh") + " --result " + result,
             ],
           },
           {
             name: "pkg",
             depends_on: ["createrepo"],
             image: "alpine/git:2.49.0",
             when: {
               status: ["success", "failure"],
             },
             volumes: [pipeline._volumes.mdb],
             environment: {
               SERVER_REF: "${SERVER_REF:-" + server + "}",
               SERVER_REMOTE: "${SERVER_REMOTE:-" + server_remote + "}",
             },
             commands: [
               "cd /mdb/" + builddir,
               'echo "engine: $DRONE_COMMIT" > buildinfo.txt',
               'echo "server: $$(git rev-parse HEAD)" >> buildinfo.txt',
               'echo "buildNo: $DRONE_BUILD_NUMBER" >> buildinfo.txt',
               'echo "serverBranch: $$SERVER_REF" >> buildinfo.txt',
               'echo "serverRepo: $$SERVER_REMOTE" >> buildinfo.txt',
               'echo "engineBranch: $DRONE_SOURCE_BRANCH" >> buildinfo.txt',
               'echo "engineRepo: https://github.com/$DRONE_REPO" >> buildinfo.txt',
               "mv buildinfo.txt ./%s/" % result,
               "yes | cp -vr ./%s/. /drone/src/%s/" % [result, result],
               "ls -l /drone/src/" + result,
               'echo "check columnstore package:"',
               "ls -l /drone/src/%s | grep columnstore" % result,
             ],
           },
         ] +
         [pipeline.publish("cmapi build")] +
         [pipeline.publish()] +
         (if (event == "cron") then [pipeline.publish("pkg latest", "latest")] else []) +
         test_steps_by_set[testSet],

  volumes: [pipeline._volumes.mdb { temp: {} }, pipeline._volumes.docker { host: { path: "/var/run/docker.sock" } }],
  trigger: {
    event: [event],
    branch: [branch],
  },
};


// ---------------------------------------------------------------------------
// Infer (SAST) pipeline. Runs Infer over ColumnStore code only and fails the
// stage if any ticket-worthy finding remains.
//   * Runs on nightly (cron) builds for the branches in infer_branches.
// ---------------------------------------------------------------------------
local infer_platform = "ubuntu:24.04";
local infer_server = "11.8-enterprise";
local infer_branches = ["stable-23.10", "develop-23.02"];

local InferPipeline() = {
  local platform = infer_platform,
  local server = infer_server,
  local arch = "amd64",
  local img = "detravi/" + std.strReplace(platform, "/", "-"),
  local server_remote = "https://github.com/mariadb-corporation/MariaDBEnterprise",
  local result = "infer",
  // Per-run S3 prefix; DRONE_BRANCH resolves at runtime so one pipeline serves
  // every branch in infer_branches.
  local publish_prefix = "${DRONE_BRANCH}/cron/${DRONE_BUILD_NUMBER}/" + server + "/" + arch + "/" + result,
  local mdb_vol = { name: "mdb", path: "/mdb" },
  local publish_url = "https://cspkg.s3.amazonaws.com/index.html?prefix=" + publish_prefix + "/",
  kind: "pipeline",
  type: "docker",
  name: std.join(" ", ["infer nightly", platform, server, arch]),
  platform: { arch: arch },
  clone: { depth: 10 },
  steps: [
    {
      name: "submodules",
      image: "alpine/git:2.49.0",
      commands: [
        "git submodule update --init --recursive",
        "git config cmake.update-submodules no",
      ],
    },
    {
      name: "clone-mdb",
      depends_on: ["submodules"],
      image: "alpine/git:2.49.0",
      volumes: [mdb_vol],
      environment: {
        SERVER_REF: "${SERVER_REF:-" + server + "}",
        SERVER_REMOTE: "${SERVER_REMOTE:-" + server_remote + "}",
        SERVER_SHA: "${SERVER_SHA:-" + server + "}",
      },
      commands: echo_running_on +
                [
                  "echo $$SERVER_REF",
                  "echo $$SERVER_REMOTE",
                  "mkdir -p /mdb/" + builddir + " && cd /mdb/" + builddir,
                  'git config --global url."https://github.com/".insteadOf git@github.com:',
                  'git -c submodule."storage/rocksdb/rocksdb".update=none -c submodule."wsrep-lib".update=none -c submodule."storage/columnstore/columnstore".update=none clone --recurse-submodules --depth 200 --branch $$SERVER_REF $$SERVER_REMOTE .',
                  "git reset --hard $$SERVER_SHA",
                  "git rev-parse --abbrev-ref HEAD && git rev-parse HEAD",
                  "git config cmake.update-submodules no",
                  "rm -rf storage/columnstore/columnstore",
                  "cp -r /drone/src /mdb/" + builddir + "/storage/columnstore/columnstore",
                ],
    },
    {
      name: "infer",
      depends_on: ["clone-mdb"],
      image: img,
      volumes: [mdb_vol],
      environment: {
        DEBIAN_FRONTEND: "noninteractive",
      },
      commands: [
        get_build_command("run_infer.sh") +
        "--distro " + platform +
        " --server " + server +
        " --install-deps" +
        " --result-dir /drone/src/" + result,
      ],
    },
    {
      // Turn the scan into MCOL tickets (MCOL-6494). stable-23.10 only;
      // develop-23.02 stays gate-only. Runs on failure too: the infer step
      // fails exactly when there are ticket-worthy findings. Idempotent:
      // ticket identity is a key label per (component, bug_type), so re-runs
      // update rather than duplicate. Add --dry-run --search-in-dry-run to
      // debug without writing to Jira.
      name: "infer-jira",
      depends_on: ["infer"],
      image: "python:3.12-slim",
      when: {
        branch: ["stable-23.10"],
        status: ["success", "failure"],
      },
      failure: "ignore",
      environment: {
        JIRA_TOKEN: {
          from_secret: "jira_token_kozhukhovskiy",
        },
      },
      commands: [
        "test -f /drone/src/" + result + "/report.json || { echo 'no report.json; skipping Jira sync'; exit 0; }",
        // Pinned to the version the integration was verified with
        "pip install --quiet requests==2.34.2",
        "python3 build/infer_to_jira.py sync" +
        " --report /drone/src/" + result + "/report.json" +
        " --label cs-infer" +
        " --branch ${DRONE_BRANCH}",
      ],
    },
    {
      name: "publish infer report",
      depends_on: ["infer"],
      image: "amazon/aws-cli:2.22.30",
      when: {
        status: ["success", "failure"],
      },
      failure: "ignore",
      environment: {
        AWS_ACCESS_KEY_ID: {
          from_secret: "aws_access_key_id",
        },
        AWS_SECRET_ACCESS_KEY: {
          from_secret: "aws_secret_access_key",
        },
        AWS_REGION: "us-east-1",
        AWS_DEFAULT_REGION: "us-east-1",
      },
      commands: [
        "test -d /drone/src/" + result + " || { echo 'no infer report to publish'; exit 0; }",
        "aws s3 sync /drone/src/" + result + " s3://cspkg/" + publish_prefix + " --only-show-errors",
        'echo "Infer report uploaded to: ' + publish_url + '"',
        make_clickable_link(publish_url),
      ],
    },
  ],
  volumes: [{ name: "mdb", temp: {} }],
  trigger: {
    event: ["cron"],
    branch: infer_branches,
  },
};


// Fails when vendored third-party code is not declared in the manifest, the
// SBOM declarations and THIRD-PARTY-NOTICES.
local VendoredCodeCheckPipeline() = {
  kind: "pipeline",
  type: "docker",
  name: "vendored code check",
  platform: { arch: "amd64" },
  clone: { depth: 10 },
  steps: [
    {
      name: "check",
      image: "alpine/git:2.49.0",
      commands: [
        "apk add --no-cache python3",
        "python3 build/check_vendored_code.py",
      ],
    },
  ],
  trigger: {
    event: ["pull_request", "cron"],
    branch: ["stable-23.10"],
  },
};


local AllPipelines =
  [
    Pipeline(b, platform, triggeringEvent, a, server, flag, "")
    for a in ["amd64"]
    for b in std.objectFields(platforms)
    for platform in ["rockylinux:8"]
    for flag in ["gcc-toolset"]
    for triggeringEvent in events
    for server in servers[current_branch]
  ] +
  [
    Pipeline(b, p, e, a, s)
    for b in std.objectFields(platforms)
    for p in platforms[b]
    for s in servers[b]
    for e in events
    for a in archs
  ] +
  [
    Pipeline(any_branch, p, "custom", a, server)
    for p in platforms[current_branch]
    for server in servers[current_branch]
    for a in archs
  ] +
  // clang
  [
    Pipeline(b, platform, triggeringEvent, a, server, "", buildenv)
    for a in ["amd64"]
    for b in std.objectFields(platforms)
    for platform in ["ubuntu:24.04"]
    for buildenv in std.objectFields(customEnvCommandsMap)
    for triggeringEvent in events
    for server in servers[current_branch]
  ] +
  [
    Pipeline(b, platform, triggeringEvent, a, server, "", "")
    for a in ["amd64"]
    for b in std.objectFields(platforms)
    for server in servers_main_support[current_branch]
    for platform in servers_main_support_platforms[current_branch]
    for triggeringEvent in events
  ] +
  [
    Pipeline(b, platform, triggeringEvent, a, server, "", "")
    for a in ["amd64"]
    for b in std.objectFields(platforms)
    for server in servers_frontier_dev[current_branch]
    for platform in servers_frontier_dev_platforms[current_branch]
    for triggeringEvent in events
  ] +
  [
    Pipeline(b, platform, triggeringEvent, a, server, flag, envcommand)
    for a in ["amd64"]
    for b in std.objectFields(platforms)
    for platform in ["ubuntu:24.04"]
    for flag in ["libcpp"]
    for envcommand in ["clang-20"]
    for triggeringEvent in events
    for server in servers[current_branch]
  ] +
  // sanitizer tests: each sanitizer test is split into two parallel stages so
  // each half fits the 8h stage limit:
  //   <key>      runs smoke + cmapi + mtr + upgrade
  //   <key>Regr  runs the regression chain only
  [
    Pipeline(b, platform, triggeringEvent, a, server, spec.flag, "", ["cmapi test", "upgrade", "test400.sh", "mtr"], spec.testSet)
    for a in ["amd64"]
    for b in std.objectFields(platforms)
    for platform in ["ubuntu:24.04"]
    for spec in [
      { flag: "UBSan", testSet: "mtr" },
      { flag: "UBSanRegr", testSet: "regression" },
      { flag: "ASan", testSet: "mtr" },
      { flag: "ASanRegr", testSet: "regression" },
    ]
    for triggeringEvent in events
    for server in servers[current_branch]
  ] +

  [];


local FinalPipeline(branch, event) = {
  kind: "pipeline",
  name: std.join(" ", ["after", branch, event]),
  steps: [
    {
      name: "notify",
      image: "plugins/slack",
      settings: {
        webhook: {
          from_secret: "slack_webhook",
        },
        template: "*" + event + (if event == "pull_request" then " <https://github.com/{{repo.owner}}/{{repo.name}}/pull/{{build.pull}}|#{{build.pull}}>" else "") +
                  " build <{{build.link}}|{{build.number}}> {{#success build.status}}succeeded{{else}}failed{{/success}}*.\n\n*Branch*: <https://github.com/{{repo.owner}}/{{repo.name}}/tree/{{build.branch}}|{{build.branch}}>\n*Commit*: <https://github.com/{{repo.owner}}/{{repo.name}}/commit/{{build.commit}}|{{truncate build.commit 8}}> {{truncate build.message.title 100 }}\n*Author*: {{ build.author }}\n*Duration*: {{since build.started}}\n*Artifacts*: https://cspkg.s3.amazonaws.com/index.html?prefix={{build.branch}}/{{build.event}}/{{build.number}}",
      },
    },
  ],
  trigger: {
    event: [event],
    branch: [branch],
    status: [
      "success",
      "failure",
    ],
  } + (if event == "cron" then { cron: ["nightly-" + std.strReplace(branch, ".", "-")] } else {}),
  depends_on: std.map(function(p) p.name, AllPipelines),
};


AllPipelines +
[
  FinalPipeline(b, "cron")
  for b in std.objectFields(platforms)
] +
[
  InferPipeline(),
  VendoredCodeCheckPipeline(),
]
