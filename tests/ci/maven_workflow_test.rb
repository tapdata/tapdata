# Run: ruby tests/ci/maven_workflow_test.rb (no Maven/network required).
require 'minitest/autorun'
require 'yaml'
require 'open3'
require 'tmpdir'
require 'fileutils'

class MavenWorkflowTest < Minitest::Test
  ROOT = File.expand_path('../..', __dir__)

  def test_image_bootstrap_uses_harbor_and_fails_before_building
    source = File.read(File.join(ROOT, 'build/build.sh'))
    block = source.split('  binfmt_image=', 2).last.split('  info ">> registry cache:', 2).first
    refute_nil block
    assert_includes block, 'harbor.internal.tapdata.io/tapdata/binfmt'
    assert_includes block, 'harbor.internal.tapdata.io/tapdata/buildkit'
    assert_includes block, '--driver-opt "image=$buildkit_image"'
    # Execute the real bootstrap block with mocked commands; verify fail-fast,
    # retry count, and no builder initialization after a QEMU failure.
    { 'pull' => 3, 'run' => 2, 'inspect' => 2 }.each do |failure, expected_pulls|
      prefix = <<~SH
        info() { :; }
        sleep() { :; }
        timeout() { shift 2; "$@"; }
        docker() {
          echo "$*"
          case "$1" in
            pull) [[ "$FAILURE" != pull ]];;
            run) [[ "$FAILURE" != run ]];;
            buildx) [[ "$2" != inspect || "$FAILURE" != inspect ]];;
          esac
        }
        builder_name=test-builder
        bootstrap() {
      SH
      output, error, status = Open3.capture3({'FAILURE' => failure}, 'bash', '-c', prefix + '  binfmt_image=' + block + "\n}\nbootstrap\n")
      refute status.success?, "#{failure}: #{output} #{error}"
      assert_equal expected_pulls, output.lines.count { |line| line.start_with?('pull ') }
      refute_includes output, 'buildx create' if failure == 'run'
    end
  end

  def workflow(name)
    YAML.load_file(File.join(ROOT, '.github/workflows', name))
  end

  def test_cache_seed_preserves_private_repository_and_configuration
    count = 0
    %w[mr-ci.yaml build.yml].each do |name|
      workflow(name).fetch('jobs').each_value do |job|
        job.fetch('steps', []).each do |step|
          script = step['run'].to_s
          next unless script.include?('rsync') && script.include?('/root/.m2')
          count += 1
          refute_includes script, '--delete'
          assert_includes script, '--ignore-existing'
          assert_includes script, '--partial-dir=.rsync-partial'
          refute_match(/--partial(?:\s|$)/, script)
          assert_includes script, "--exclude='/com/tapdata/***'"
          assert_includes script, "--exclude='/io/tapdata/***'"
          assert_includes script, 'tapdata/repository/ /root/.m2/repository/'
        end
      end
    end
    assert_equal 3, count
  end

  def test_scan_uses_same_profile_and_stops_after_build_failure
    job = workflow('mr-ci.yaml').fetch('jobs').fetch('Scan-Tapdata')
    steps = job.fetch('steps')
    refute steps.any? { |step| step['name'] == 'Resolve TM IT classes' },
           'TM IT runs on GitHub-hosted ubuntu-latest runners via engine-it.yml, not inside Scan-Tapdata'

    script = steps.find { |step| step['name'] == 'Build Tapdata - And Analyze' }.fetch('run')
    script = script.gsub(/\$\{\{.*?\}\}/m, 'fixture')
    [0, 17].each do |build_status|
      out, err, status = Open3.capture3(
        {'SONAR_EVENT_NAME' => 'push', 'SONAR_BRANCH' => 'develop'},
        'bash', '-c', <<~SH)
          set -eo pipefail
          update-alternatives() { :; }
          cd() { :; }
          mvn() {
            printf '%s\n' "$*"
            if [[ "$1" == -U && "$2" == clean ]]; then return #{build_status}; fi
          }
          #{script}
        SH
      assert_includes out, '-U clean install -T1C -Dmaven.compile.fork=true -Dtm.skipITs=true -DskipITs=true -P idaas'
      scanner = '-B -P idaas org.sonarsource.scanner.maven:sonar-maven-plugin:sonar'
      if build_status.nonzero?
        assert_equal build_status, status.exitstatus
        refute_includes out, scanner
      else
        assert status.success?, err
        assert_includes out, scanner
      end
    end

    # PR partial mode runs full reactor compile (-DskipTests) then targeted verify -pl ... -amd + PR sonar
    out_p, err_p, st_p = Open3.capture3(
      {
        'SONAR_EVENT_NAME' => 'pull_request',
        'SONAR_PR_KEY' => '3692',
        'SONAR_PR_BRANCH' => 'feat/demo',
        'SONAR_PR_BASE' => 'develop',
        'SONAR_BUILD_SCOPE' => 'partial',
        'SONAR_CHANGED_MODULES' => 'iengine/iengine-app',
      },
      'bash', '-c', <<~SH)
        set -eo pipefail
        update-alternatives() { :; }
        cd() { :; }
        mvn() { printf '%s\\n' "$*"; }
        #{script}
      SH
    assert st_p.success?, err_p
    assert_includes out_p, '-U install -T1C -Dmaven.compile.fork=true -DskipTests -Dtm.skipITs=true -DskipITs=true -P idaas'
    assert_includes out_p, '-B verify -T1C -Dmaven.compile.fork=true -Dtm.skipITs=true -DskipITs=true -P idaas -pl iengine/iengine-app -amd'
    assert_includes out_p, '-Dsonar.java.skipUnchanged=true'
    refute_includes out_p, '-Dsonar.inclusions='
    assert_equal 120, job.fetch('timeout-minutes')
  end

  def test_pr_incremental_sonar_scope_and_branch_safety
    scope_script = workflow('mr-ci.yaml').fetch('jobs').fetch('Scan-Tapdata').fetch('steps')
      .find { |step| step['name'] == 'Resolve PR incremental Sonar scope' }.fetch('run')
      .split('# BEGIN sonar scope', 2).last.split('# END sonar scope', 2).first

    Dir.mktmpdir do |dir|
      git = ->(*args) { Open3.capture3('git', '-C', dir, *args) }
      git.call('init', '-b', 'develop')
      git.call('config', 'user.email', 'ci@tapdata.io')
      git.call('config', 'user.name', 'ci')
      File.write(File.join(dir, 'pom.xml'), '<project><modules><module>manager</module><module>iengine</module></modules></project>')
      FileUtils.mkdir_p(File.join(dir, 'iengine/iengine-app/src/main/java'))
      FileUtils.mkdir_p(File.join(dir, 'iengine/iengine-app/src/it/java'))
      FileUtils.mkdir_p(File.join(dir, 'iengine/hazelcast-lib/src/main/java'))
      FileUtils.mkdir_p(File.join(dir, 'manager/tm/src/main/java'))
      FileUtils.mkdir_p(File.join(dir, '.github/scripts'))
      File.write(File.join(dir, 'iengine/pom.xml'), '<project><modules><module>iengine-app</module></modules></project>')
      File.write(File.join(dir, 'iengine/iengine-app/pom.xml'), '<project><artifactId>iengine-app</artifactId></project>')
      File.write(File.join(dir, 'iengine/hazelcast-lib/pom.xml'), '<project><artifactId>hazelcast-lib</artifactId></project>')
      File.write(File.join(dir, 'manager/pom.xml'), '<project><modules><module>tm</module></modules></project>')
      File.write(File.join(dir, 'manager/tm/pom.xml'), '<project><artifactId>tm</artifactId></project>')
      File.write(File.join(dir, 'iengine/iengine-app/src/main/java/A.java'), 'class A {}')
      git.call('add', '.')
      git.call('commit', '-m', 'base')
      base_sha = git.call('rev-parse', 'HEAD').first.strip

      run_scope = lambda do |env|
        env_file = File.join(dir, 'gh.env')
        File.write(env_file, '')
        _o, e, s = Open3.capture3({'GITHUB_ENV' => env_file, 'SONAR_PR_BASE_SHA' => base_sha}.merge(env),
                                  'bash', '-c', "set -euo pipefail\n#{scope_script}", chdir: dir)
        assert s.success?, e
        File.readlines(env_file, chomp: true).each_with_object({}) { |l, h| k, v = l.split('=', 2); h[k] = v }
      end

      # 1. Single reactor leaf module
      File.write(File.join(dir, 'iengine/iengine-app/src/main/java/A.java'), 'class A { int x; }')
      git.call('add', '-A')
      git.call('commit', '-m', 'modify iengine-app')
      res_partial = run_scope.call('SONAR_EVENT_NAME' => 'pull_request')
      assert_equal 'partial', res_partial['SONAR_BUILD_SCOPE']
      assert_equal 'iengine/iengine-app', res_partial['SONAR_CHANGED_MODULES']

      # 2. Push branch mode NEVER restricts modules
      res_push = run_scope.call('SONAR_EVENT_NAME' => 'push')
      assert_equal 'full', res_push['SONAR_BUILD_SCOPE']
      assert_equal '', res_push['SONAR_CHANGED_MODULES']

      # 3. Root pom.xml change safely falls back to full build
      File.write(File.join(dir, 'pom.xml'), '<project><modules><module>manager</module><module>iengine</module></modules><!-- touch --></project>')
      git.call('add', 'pom.xml')
      git.call('commit', '-m', 'touch root pom')
      res_root = run_scope.call('SONAR_EVENT_NAME' => 'pull_request')
      assert_equal 'full', res_root['SONAR_BUILD_SCOPE']

      # 4. Non-reactor POM directory (e.g. iengine/hazelcast-lib) is NOT passed to -pl
      git.call('reset', '--hard', base_sha)
      File.write(File.join(dir, 'iengine/hazelcast-lib/src/main/java/H.java'), 'class H {}')
      git.call('add', 'iengine/hazelcast-lib/src/main/java/H.java')
      git.call('commit', '-m', 'touch non-reactor module')
      res_non_reactor = run_scope.call('SONAR_EVENT_NAME' => 'pull_request')
      assert_equal 'none', res_non_reactor['SONAR_BUILD_SCOPE']
      assert_equal '', res_non_reactor['SONAR_CHANGED_MODULES']

      # 5. Pure src/it/ change skips redundant unit tests (IT runs on official runner)
      git.call('reset', '--hard', base_sha)
      File.write(File.join(dir, 'iengine/iengine-app/src/it/java/SampleIT.java'), 'class SampleIT {}')
      git.call('add', 'iengine/iengine-app/src/it/java/SampleIT.java')
      git.call('commit', '-m', 'it only')
      res_it_only = run_scope.call('SONAR_EVENT_NAME' => 'pull_request')
      assert_equal 'none', res_it_only['SONAR_BUILD_SCOPE']
      assert_equal '', res_it_only['SONAR_CHANGED_MODULES']
    end
  end

  def test_official_runner_it_workflow_uses_prepare_and_offline_parallel_shards
    wf = workflow('engine-it.yml')
    assert_equal "${{ github.event_name == 'pull_request' }}", wf.fetch('concurrency').fetch('cancel-in-progress')
    jobs = wf.fetch('jobs')
    assert_equal %w[prepare tm-it engine-it-lite engine-it-realdb enterprise-compat it-gate-summary], jobs.keys
    jobs.each do |name, job|
      assert_equal 'ubuntu-latest', job.fetch('runs-on'), "job #{name} must run on GitHub-hosted ubuntu-latest"
    end
    prep_steps = jobs.fetch('prepare').fetch('steps')
    step_names = prep_steps.map { |s| s['name'] }
    assert_operator step_names.index('Verify benchmark connectors integrity'), :<,
                    step_names.index('Save benchmark connectors cache'),
                    'connectors must be verified before saving to immutable GitHub cache'
    upload_step = prep_steps.find { |s| s['name'].start_with?('Upload dynamic run bundle') }
    assert_equal 0, upload_step.fetch('with').fetch('compression-level')
    assert_equal '${{ steps.plan.outputs.bundle_name }}', upload_step.fetch('with').fetch('name')

    prep_run = prep_steps.map { |s| s['run'].to_s }.join("\n")
    assert_includes prep_run, '--shard-index 1 --shard-total 2'
    assert_includes prep_run, '--shard-index 2 --shard-total 2'
    assert_includes prep_run, 'tapdata-m2-delta.tar'
    assert_includes prep_run, 'comm -13'
    refute_includes prep_run, 'mysql-connector'

    %w[tm-it engine-it-lite engine-it-realdb].each do |name|
      job_steps = jobs.fetch(name).fetch('steps')
      dl = job_steps.find { |s| s['uses'] == 'actions/download-artifact@v4' }
      assert_equal '${{ needs.prepare.outputs.bundle_name }}', dl.fetch('with').fetch('name'),
                   "job #{name} must reference prepare bundle_name output for re-run failed jobs safety"
      run_text = job_steps.map { |s| s['run'].to_s }.join("\n")
      assert_includes run_text, 'mvn -B -o -Pit', "job #{name} must execute Maven strictly offline (-o)"
    end
    realdb_run = jobs.fetch('engine-it-realdb').fetch('steps').map { |s| s['run'].to_s }.join("\n")
    assert_includes realdb_run, 'postgres:15'
    assert_includes realdb_run, 'wal_level=logical'
    assert_includes realdb_run, 'mongo:6'
  end

  def sonar_parameters(env)
    script = workflow('mr-ci.yaml').fetch('jobs').fetch('Scan-Tapdata').fetch('steps')
      .find { |step| step['name'] == 'Build Tapdata - And Analyze' }.fetch('run')
      .split('# BEGIN sonar mode', 2).last.split('# END sonar mode', 2).first
    Open3.capture3({'SONAR_EVENT_NAME' => '', 'SONAR_BRANCH' => '',
                   'SONAR_PR_KEY' => '', 'SONAR_PR_BRANCH' => '', 'SONAR_PR_BASE' => ''}.merge(env),
                  'bash', '-c', script + "\nprintf '%s\\n' \"\${sonar_args[@]}\"\n")
  end

  def test_pr_analysis_excludes_branch_mode_and_enables_java_optimization
    out, err, status = sonar_parameters('SONAR_EVENT_NAME' => 'pull_request',
                                       'SONAR_PR_KEY' => '3515',
                                       'SONAR_PR_BRANCH' => 'codex/fix-tap-number-unit-tests',
                                       'SONAR_PR_BASE' => 'develop')
    assert status.success?, err
    assert_equal ['-Dsonar.pullrequest.key=3515',
                  '-Dsonar.pullrequest.branch=codex/fix-tap-number-unit-tests',
                  '-Dsonar.pullrequest.base=develop',
                  '-Dsonar.java.skipUnchanged=true'], out.lines.map(&:strip)
    refute_includes out, '-Dsonar.branch.name'
  end

  def test_non_pr_analysis_keeps_full_branch_analysis
    %w[push workflow_dispatch schedule].each do |event|
      out, err, status = sonar_parameters('SONAR_EVENT_NAME' => event, 'SONAR_BRANCH' => 'develop')
      assert status.success?, err
      assert_equal "-Dsonar.branch.name=develop\n", out
    end
  end

  def test_bad_or_missing_pr_metadata_is_not_silently_treated_as_branch
    [{}, {'SONAR_PR_KEY' => 'invalid'},
     {'SONAR_PR_KEY' => '3515', 'SONAR_PR_BRANCH' => 'feature', 'SONAR_PR_BASE' => ''}].each do |env|
      out, _err, status = sonar_parameters({'SONAR_EVENT_NAME' => 'pull_request'}.merge(env))
      refute status.success?
      assert_empty out
    end
  end

  def test_pr_source_branch_is_passed_literally
    branch = 'feature/$(id)'
    out, err, status = sonar_parameters('SONAR_EVENT_NAME' => 'pull_request',
                                       'SONAR_PR_KEY' => '3515', 'SONAR_PR_BRANCH' => branch,
                                       'SONAR_PR_BASE' => 'develop')
    assert status.success?, err
    assert_includes out.lines.map(&:strip), "-Dsonar.pullrequest.branch=#{branch}"
  end

  def test_checkout_validates_source_and_fetches_target_without_merging
    steps = workflow('mr-ci.yaml').fetch('jobs').fetch('Scan-Tapdata').fetch('steps')
    step = steps.find { |s| s['name'] == 'Checkout Tapdata Code' }
    assert_equal '${{ secrets.GITEE_USER }}', step.fetch('env').fetch('GITEE_USER')
    script = step.fetch('run')
    assert_includes script, 'SONAR_PR_HEAD_SHA'
    assert_includes script, 'refs/remotes/origin/$SONAR_PR_BASE'
    assert_includes script, 'SONAR_PR_BASE_SHA'
    assert_includes script, '--reference-if-able'
    assert_includes script, '--dissociate'
    refute_includes script, 'git fetch --tags'
    refute_match(/git (merge |checkout .*merge)/, script)
    comment = steps.find { |s| s['name'] == 'Send SonarQube Quality Gate to Pr Comment' }.fetch('run')
    assert_includes comment, '--pull-request="$SONAR_PR_KEY"'

    # Execute the real git-cache checkout block against a local bare origin (cold + warm)
    checkout_block = script.split('# BEGIN git cache checkout', 2).last.split('# END git cache checkout', 2).first
    Dir.mktmpdir do |dir|
      origin = File.join(dir, 'origin.git')
      seed = File.join(dir, 'seed')
      cache_root = File.join(dir, 'cache')
      work = File.join(dir, 'work')
      FileUtils.mkdir_p(work)
      assert system('git', 'init', '--bare', '-q', origin)
      assert system('git', 'init', '-q', '-b', 'develop', seed)
      assert system('git', '-C', seed, 'config', 'user.email', 'ci@tapdata.io')
      assert system('git', '-C', seed, 'config', 'user.name', 'ci')
      File.write(File.join(seed, 'README.md'), "base\n")
      assert system('git', '-C', seed, 'add', '.')
      assert system('git', '-C', seed, 'commit', '-q', '-m', 'base')
      assert system('git', '-C', seed, 'remote', 'add', 'origin', origin)
      assert system('git', '-C', seed, 'push', '-q', 'origin', 'develop')
      assert system('git', '-C', seed, 'checkout', '-q', '-b', 'feat/demo')
      File.write(File.join(seed, 'README.md'), "feat\n")
      assert system('git', '-C', seed, 'commit', '-q', '-am', 'feat')
      head_sha = `git -C #{seed} rev-parse HEAD`.strip
      assert system('git', '-C', seed, 'push', '-q', 'origin', 'feat/demo')

      2.times do |run_idx|
        _out, err, status = Open3.capture3(
          {
            'TAPDATA_REPO_OVERRIDE' => origin,
            'GIT_CACHE_ROOT' => cache_root,
            'GITEE_USER' => 'unused',
            'SONAR_BRANCH' => 'feat/demo',
            'SONAR_EVENT_NAME' => 'pull_request',
            'SONAR_PR_BASE' => 'develop',
          },
          'bash', '-c', "set -euo pipefail\n#{checkout_block}",
          chdir: work
        )
        assert status.success?, "run #{run_idx} failed: #{err}"
        assert_equal head_sha, `git -C #{File.join(work, 'tapdata')} rev-parse HEAD`.strip
        refute File.exist?(File.join(work, 'tapdata/.git/objects/info/alternates')),
               'clone must be dissociated from shared mirror cache'
      end
    end
  end

  def test_regression_suite_is_automatically_run_without_private_runner_or_secrets
    regression = workflow('ci-workflow-regression.yml')
    triggers = regression['on'] || regression[true] # Psych/YAML 1.1 treats "on" as true.
    assert triggers.key?('pull_request')
    assert_equal triggers.fetch('push').fetch('paths'), triggers.fetch('pull_request').fetch('paths')
    job = regression.fetch('jobs').fetch('regression')
    assert_equal 'ubuntu-latest', job.fetch('runs-on')
    assert_equal 5, job.fetch('timeout-minutes')
    assert_equal({'contents' => 'read'}, regression.fetch('permissions'))
    checkout = job.fetch('steps').find { |step| step['uses'] == 'actions/checkout@v4' }
    assert_equal false, checkout.fetch('with').fetch('persist-credentials')
    commands = job.fetch('steps').map { |step| step['run'].to_s }.join("\n")
    assert_includes commands, 'ruby tests/ci/maven_workflow_test.rb'
    refute_includes commands, 'secrets.'
  end

  def test_all_rsync_credentials_come_from_secret_and_are_not_interpolated_into_shell
    count = 0
    %w[mr-ci.yaml build.yml].each do |name|
      workflow(name).fetch('jobs').each_value do |job|
        Array(job['steps']).each do |step|
          script = step['run'].to_s
          next unless script.include?('/tmp/rsync.passwd')
          count += 1
          label = "#{name}: #{step['name']}"
          assert_equal '${{ secrets.RSYNC_PASSWORD }}', step.fetch('env').fetch('RSYNC_PASSWORD'), label
          assert_includes script, ': "${RSYNC_PASSWORD:?RSYNC_PASSWORD secret is required}"', label
          assert_includes script, 'umask 077', label
          write = %q{printf '%s\n' "$RSYNC_PASSWORD" > /tmp/rsync.passwd}
          cleanup = %q{trap 'rm -f /tmp/rsync.passwd' EXIT}
          assert_includes script, write, label
          assert_includes script, cleanup, label
          assert_operator script.index(cleanup), :<, script.index(write), label
          assert_operator script.index('umask 077'), :<, script.index(write), label
          refute_match(/echo[^\n]*>\s*\/tmp\/rsync\.passwd/, script, label)
          refute_includes script, '${{ secrets.RSYNC_PASSWORD }}', label
        end
      end
    end
    assert_operator count, :>, 0
  end

  def test_api_snapshot_cache_is_refreshed_before_build
    cleanup = 'rm -rf /root/.m2/repository/io/tapdata/tapdata-api/2.0.12-SNAPSHOT'
    count = 0
    %w[mr-ci.yaml build.yml].each do |name|
      workflow(name).fetch('jobs').each_value do |job|
        job.fetch('steps', []).each do |step|
          script = step['run'].to_s
          next unless step['name'] == 'Patch Maven Dependens'

          count += 1
          label = "#{name}: #{step['name']}"
          assert_includes script, cleanup, label
          assert_operator script.index(cleanup), :<, script.index('rsync '), label
          refute_match(%r{rm -rf /root/.m2/repository/io/tapdata(?:\s|$)}, script, label)
        end
      end
    end
    assert_equal 3, count
  end

  def test_enterprise_compat_gate_enforces_trust_boundary_scope_and_exact_run_id_polling
    wf = workflow('engine-it.yml')
    jobs = wf.fetch('jobs')
    compat = jobs.fetch('enterprise-compat')
    assert_equal "${{ github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository }}",
                 compat.fetch('if')

    summary = jobs.fetch('it-gate-summary')
    assert_includes summary.fetch('needs'), 'enterprise-compat'
    reconcile = summary.fetch('steps').find { |s| s['name'] == 'Reconcile 100% OSS TM & Engine IT coverage' }
    assert_equal '${{ needs.enterprise-compat.result }}', reconcile.fetch('env').fetch('ENTERPRISE_COMPAT_RESULT')
    assert_includes reconcile.fetch('run'), 'IS_FORK_PR'
    assert_includes reconcile.fetch('run'), 'ENTERPRISE_COMPAT_RESULT'

    scope_step = compat.fetch('steps').find { |s| s['name'] == 'Detect enterprise-affecting changes' }
    dispatch_step = compat.fetch('steps').find { |s| s['name'] == 'Dispatch enterprise-it.yml & await exact run conclusion' }
    assert_equal '${{ secrets.TAPDATA_ENT_CICD_TOKEN }}', dispatch_step.fetch('env').fetch('GH_TOKEN')
    assert_includes dispatch_step.fetch('run'), 'X-GitHub-Api-Version: 2026-03-10'
    assert_includes dispatch_step.fetch('run'), 'return_run_details: true'
    assert_includes dispatch_step.fetch('run'), '.workflow_run_id'

    scope_block = scope_step.fetch('run').split('# BEGIN enterprise compat scope check', 2).last
                            .split('# END enterprise compat scope check', 2).first
    dispatch_block = dispatch_step.fetch('run').split('# BEGIN enterprise compat dispatch', 2).last
                                  .split('# END enterprise compat dispatch', 2).first

    Dir.mktmpdir do |dir|
      bin_dir = File.join(dir, 'bin')
      FileUtils.mkdir_p(bin_dir)
      fake_gh = File.join(bin_dir, 'gh')
      File.write(fake_gh, <<~'SH')
        #!/usr/bin/env bash
        set -euo pipefail
        if [[ "$*" == *"/pulls/42/files"* ]]; then
          printf '%s\n' ${FAKE_PR_FILES:-}
          exit 0
        fi
        if [[ "$*" == *"/contents/.github/workflows/enterprise-it.yml"* ]]; then
          if [[ "${FAKE_ENT_WF_MISSING:-0}" == "1" ]]; then
            exit 1
          fi
          echo "d29ya2Zsb3c="
          exit 0
        fi
        if [[ "$*" == *"/dispatches"* ]]; then
          payload="$(cat)"
          printf '%s' "$payload" | jq -e '.return_run_details == true and (.inputs.oss_sha | length == 40)' >/dev/null
          echo '{"workflow_run_id": 987654321, "html_url": "https://github.com/tapdata/tapdata-enterprise/actions/runs/987654321"}'
          exit 0
        fi
        if [[ "$*" == *"/actions/runs/987654321"* ]]; then
          count_file="${FAKE_POLL_COUNTER:?}"
          n=0
          [[ -f "$count_file" ]] && n="$(cat "$count_file")"
          n=$((n + 1))
          echo "$n" > "$count_file"
          if [[ "$n" -eq 1 ]]; then
            printf 'in_progress\t\thttps://github.com/tapdata/tapdata-enterprise/actions/runs/987654321\n'
          else
            printf 'completed\t%s\thttps://github.com/tapdata/tapdata-enterprise/actions/runs/987654321\n' "${FAKE_RUN_CONCLUSION:-success}"
          fi
          exit 0
        fi
        echo "unexpected gh invocation: $*" >&2
        exit 1
      SH
      File.chmod(0o755, fake_gh)

      path_env = "#{bin_dir}:#{ENV['PATH']}"

      # 1) Non-matching PR (docs only) skips dispatch
      out_file = File.join(dir, 'out_docs')
      _out, err, status = Open3.capture3(
        {
          'PATH' => path_env,
          'GITHUB_OUTPUT' => out_file,
          'EVENT_NAME' => 'pull_request',
          'REPOSITORY' => 'tapdata/tapdata',
          'PR_NUMBER' => '42',
          'FAKE_PR_FILES' => 'README.md docs/guide.md',
        },
        'bash', '-c', "set -euo pipefail\n#{scope_block}"
      )
      assert status.success?, err
      assert_includes File.read(out_file), 'should_run=false'

      # 2) Matching PR (manager/tm-api) enables dispatch
      out_file_match = File.join(dir, 'out_match')
      _out, err, status = Open3.capture3(
        {
          'PATH' => path_env,
          'GITHUB_OUTPUT' => out_file_match,
          'EVENT_NAME' => 'pull_request',
          'REPOSITORY' => 'tapdata/tapdata',
          'PR_NUMBER' => '42',
          'FAKE_PR_FILES' => 'README.md manager/tm-api/src/main/java/Foo.java',
        },
        'bash', '-c', "set -euo pipefail\n#{scope_block}"
      )
      assert status.success?, err
      assert_includes File.read(out_file_match), 'should_run=true'

      # 3) Dispatch + exact run_id polling succeeds when enterprise run concludes success
      counter_ok = File.join(dir, 'poll_ok')
      summary_md = File.join(dir, 'summary.md')
      _out, err, status = Open3.capture3(
        {
          'PATH' => path_env,
          'GH_TOKEN' => 'dummy-token',
          'EVENT_NAME' => 'pull_request',
          'INPUT_ENT_REF' => '',
          'PR_BASE_REF' => 'develop',
          'CURRENT_REF_NAME' => 'develop',
          'OSS_SHA' => 'a' * 40,
          'ENT_REPO' => 'tapdata/tapdata-enterprise',
          'ENT_WORKFLOW' => 'enterprise-it.yml',
          'POLL_INTERVAL_SECONDS' => '0',
          'MAX_WAIT_SECONDS' => '30',
          'FAKE_POLL_COUNTER' => counter_ok,
          'FAKE_RUN_CONCLUSION' => 'success',
          'GITHUB_STEP_SUMMARY' => summary_md,
        },
        'bash', '-c', "set -euo pipefail\n#{dispatch_block}"
      )
      assert status.success?, err
      assert_includes File.read(summary_md), '#987654321'

      # 4) Dispatch fails PR when enterprise run concludes failure
      counter_fail = File.join(dir, 'poll_fail')
      _out, _err, status = Open3.capture3(
        {
          'PATH' => path_env,
          'GH_TOKEN' => 'dummy-token',
          'EVENT_NAME' => 'pull_request',
          'INPUT_ENT_REF' => '',
          'PR_BASE_REF' => 'develop',
          'CURRENT_REF_NAME' => 'develop',
          'OSS_SHA' => 'a' * 40,
          'ENT_REPO' => 'tapdata/tapdata-enterprise',
          'ENT_WORKFLOW' => 'enterprise-it.yml',
          'POLL_INTERVAL_SECONDS' => '0',
          'MAX_WAIT_SECONDS' => '30',
          'FAKE_POLL_COUNTER' => counter_fail,
          'FAKE_RUN_CONCLUSION' => 'failure',
        },
        'bash', '-c', "set -euo pipefail\n#{dispatch_block}"
      )
      refute status.success?, 'Enterprise failure conclusion must fail OSS PR gate'

      # 5) Legacy release-v* branch without enterprise-it.yml skips gracefully, while develop fails
      _out, err, status = Open3.capture3(
        {
          'PATH' => path_env,
          'GH_TOKEN' => 'dummy-token',
          'EVENT_NAME' => 'pull_request',
          'INPUT_ENT_REF' => '',
          'PR_BASE_REF' => 'release-v4.24.0',
          'CURRENT_REF_NAME' => 'release-v4.24.0',
          'OSS_SHA' => 'a' * 40,
          'ENT_REPO' => 'tapdata/tapdata-enterprise',
          'ENT_WORKFLOW' => 'enterprise-it.yml',
          'POLL_INTERVAL_SECONDS' => '0',
          'MAX_WAIT_SECONDS' => '30',
          'FAKE_ENT_WF_MISSING' => '1',
        },
        'bash', '-c', "set -euo pipefail\n#{dispatch_block}"
      )
      assert status.success?, err

      _out, _err, status = Open3.capture3(
        {
          'PATH' => path_env,
          'GH_TOKEN' => 'dummy-token',
          'EVENT_NAME' => 'pull_request',
          'INPUT_ENT_REF' => '',
          'PR_BASE_REF' => 'develop',
          'CURRENT_REF_NAME' => 'develop',
          'OSS_SHA' => 'a' * 40,
          'ENT_REPO' => 'tapdata/tapdata-enterprise',
          'ENT_WORKFLOW' => 'enterprise-it.yml',
          'POLL_INTERVAL_SECONDS' => '0',
          'MAX_WAIT_SECONDS' => '30',
          'FAKE_ENT_WF_MISSING' => '1',
        },
        'bash', '-c', "set -euo pipefail\n#{dispatch_block}"
      )
      refute status.success?, 'Missing enterprise-it.yml on develop must fail'
    end
  end
end
