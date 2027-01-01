#
# Fluentd
#
#    Licensed under the Apache License, Version 2.0 (the "License");
#    you may not use this file except in compliance with the License.
#    You may obtain a copy of the License at
#
#        http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.
#

require 'fluent/plugin/input'

module Fluent::Plugin
  class TailInput < Fluent::Plugin::Input
    # Discover files matching the configured paths and refresh file watchers.
    # Periodic refreshes reconcile the discovered files with the active watchers.
    module DirWatcher
      # A component of a path which contains one of these characters may match a
      # directory which is not named by the component itself, that is a
      # directory which may be created later.
      WILDCARD_CHARS = /[*?\[{]/

      def extended_glob_pattern(path)
        path.include?('*') || path.include?('?') || /\[.*\]/.match?(path)
      end

      # Curly braces is not supported with default path_delimiter
      # because the default delimiter of path is ",".
      # This should be collided for wildcard pattern for curly braces and
      # be handled as an error on #configure.
      def use_glob?(path)
        if @glob_policy == :always
          # For future extensions, we decided to use `always' term to handle
          # regular expressions as much as possible.
          # This is because not using `true' as a returning value
          # when choosing :always here.
          extended_glob_pattern(path) || /\{.*,.*\}/.match?(path)
        elsif @glob_policy == :extended
          extended_glob_pattern(path)
        elsif @glob_policy == :backward_compatible
          path.include?('*')
        end
      end

      def expand_paths_raw
        date = Fluent::EventTime.now
        paths = []
        # With follow_symlinks false, the depth of the leading directories for
        # the components of each file, and the components of each path found.
        # Another path can find the same file with another spelling, like `./'
        # or a relative path, so a file is counted by its components.
        depths = {}
        keys = {}
        # Use one current directory for the whole listing, because it can change.
        cwd = current_dir unless @follow_symlinks
        @paths.each { |configured|
          path = if @path_timezone
                   @path_formatters[configured].call(date)
                 else
                   date.to_time.strftime(configured)
                 end
          glob = use_glob?(path)
          if glob
            matched = Dir.glob(path)
            found = matched.select { |p|
              begin
                is_file = !File.directory?(p)
                if (File.readable?(p) || have_read_capability?) && is_file
                  if @limit_recently_modified && File.mtime(p) < (date.to_time - @limit_recently_modified)
                    false
                  else
                    true
                  end
                else
                  if is_file
                    unless @ignore_list.include?(p)
                      log.warn "#{p} unreadable. It is excluded and would be examined next time."
                      @ignore_list << p if @ignore_repeated_permission_error
                    end
                  else
                    log.debug { "#{p} is a directory. It is excluded." }
                  end
                  false
                end
              rescue Errno::ENOENT, Errno::EACCES
                log.debug { "#{p} is missing after refresh file list" }
                false
              end
            }
          else
            # When file is not created yet, Dir.glob returns an empty array. So just add when path is static.
            found = [path]
          end
          unless @follow_symlinks
            depth = leading_dir_depth(configured, path, glob, cwd)
            # Count also a file which limit_recently_modified leaves out now, so
            # that its mtime does not change the decision of another path.
            (glob && @paths.size > 1 ? matched : found).each { |file|
              key = keys[file] ||= normalized_path_parts(file, cwd)
              # Braces can make a path from the root out of a pattern which does
              # not start there. The current directory is not one of its directories.
              file_depth = rooted_path?(file) && !rooted_path?(configured) ? 0 : depth
              depths[key] = [depths[key], file_depth].compact.min
            }
          end
          paths.concat(found)
        }
        excluded = @exclude_path.map { |path|
          path = if @path_timezone
                   @exclude_path_formatters[path].call(date)
                 else
                   date.to_time.strftime(path)
                 end
          use_glob?(path) ? Dir.glob(path) : path
        }.flatten.uniq
        paths -= excluded
        return paths if @follow_symlinks

        # Count the components to check from the end of the path, because the
        # current directory of a relative path can be moved or removed.
        sizes = paths.to_h { |path| [path, keys[path][1].size - depths[keys[path]]] }
        # The watchers look up their paths here, so keep the ones which this listing does not have.
        watched = @tails.keys + @tails_rotate_wait.keys.map(&:path)
        @link_check_sizes = @link_check_sizes.slice(*watched).merge(sizes)
        reject_symlinks(paths)
      end

      def expand_paths
        # filter out non existing files, so in case pattern is without '*' we don't do unnecessary work
        hash = {}
        expand_paths_raw.select { |path|
          File.exist?(path)
        }.each { |path|
          # Even we just checked for existence, there is a race condition here as
          # of which stat() might fail with ENOENT. See #3224.
          begin
            target_info = TargetInfo.new(path, Fluent::FileWrapper.stat(path).ino)
            if @follow_inodes
              hash[target_info.ino] = target_info
            else
              hash[target_info.path] = target_info
            end
          rescue Errno::ENOENT, Errno::EACCES  => e
            log.warn "expand_paths: stat() for #{path} failed with #{e.class.name}. Skip file."
          end
        }
        hash
      end

      def existence_path
        hash = {}
        @tails.each {|path, tw|
          if @follow_inodes
            hash[tw.ino] = TargetInfo.new(tw.path, tw.ino)
          else
            hash[tw.path] = TargetInfo.new(tw.path, tw.ino)
          end
        }
        hash
      end

      # in_tail with '*' path doesn't check rotation file equality at refresh phase.
      # So you should not use '*' path when your logs will be rotated by another tool.
      # It will cause log duplication after updated watch files.
      # In such case, you should separate log directory and specify two paths in path parameter.
      # e.g. path /path/to/dir/*,/path/to/rotated_logs/target_file
      def refresh_watchers
        @watcher_refresh_monitor.synchronize do
          return if before_shutdown? || @shutdown_start_time

          refresh_watchers_raw
        end
      end

      def refresh_watchers_raw
        target_paths_hash = expand_paths
        existence_paths_hash = existence_path

        log.debug {
          target_paths_str = target_paths_hash.collect { |key, target_info| target_info.path }.join(",")
          existence_paths_str = existence_paths_hash.collect { |key, target_info| target_info.path }.join(",")
          "tailing paths: target = #{target_paths_str} | existing = #{existence_paths_str}"
        }

        removed_hash = existence_paths_hash.reject {|key, value| target_paths_hash.key?(key)}
        added_hash = target_paths_hash.reject {|key, value| existence_paths_hash.key?(key)}

        if @follow_inodes
          # A TailWatcher waiting for `rotate_wait` still reads its inode, so do not start a second one for it.
          @tails_rotate_wait.each_value do |v|
            target = added_hash.delete(v[:ino])
            log.debug { "skip #{target.path} (inode: #{target.ino}) because a watcher waiting rotate_wait still reads it" } if target
          end
        end

        # If an existing TailWatcher already follows a target path with the different inode,
        # it means that the TailWatcher following the rotated file still exists. In this case,
        # `refresh_watcher` can't start the new TailWatcher for the new current file. So, we
        # should output a warning log in order to prevent silent collection stops.
        # (Such as https://github.com/fluent/fluentd/pull/4327)
        # (Usually, such a TailWatcher should be removed from `@tails` in `update_watcher`.)
        # (The similar warning may work for `@follow_inodes true` too. Just limiting the case
        # to suppress the impact to existing logics.)
        unless @follow_inodes
          target_paths_hash.each do |path, target|
            next unless @tails.key?(path)
            # We can't use `existence_paths_hash[path].ino` because it is from `TailWatcher.ino`,
            # which is very unstable parameter. (It can be `nil` or old).
            # So, we need to use `TailWatcher.pe.read_inode`.
            existing_watcher_inode = @tails[path].pe.read_inode
            if existing_watcher_inode != target.ino
              log.warn "Could not follow a file (inode: #{target.ino}) because an existing watcher for that filepath follows a different inode: #{existing_watcher_inode} (e.g. keeps watching a already rotated file). If you keep getting this message, please restart Fluentd.",
                filepath: target.path
            end
          end
        end

        stop_watchers(removed_hash, unwatched: !@follow_inodes) unless removed_hash.empty?
        unwatch_removed_inodes(target_paths_hash) if @follow_inodes
        start_watchers(added_hash) unless added_hash.empty?
        @metrics.tracked.set(@tails.size)
        @startup = false if @startup
      end

      # When using @follow_inodes, need this to unwatch the rotated old inode when it disappears.
      # After `update_watcher` detaches an old TailWatcher, the inode is lost from the `@tails`.
      # So that inode can't be contained in `removed_hash`, and can't be unwatched by `stop_watchers`.
      #
      # Inodes still read by a watcher waiting for `rotate_wait` are kept. Compaction only updates
      # the entries that remain in the position file, so such a watcher would otherwise write its
      # position into the line of another file.
      def unwatch_removed_inodes(target_paths_hash)
        return unless @pf
        draining_hash = @tails_rotate_wait.to_h { |tw, v| [v[:ino], TargetInfo.new(tw.path, v[:ino])] }
        @pf.unwatch_removed_targets(draining_hash.merge(target_paths_hash))
      end

      private

      # Split a directory path into the root directory it starts from and the
      # components below it, so that the path can be walked from its topmost
      # directory: `/base/logs' gives `/' and [`base', `logs'], and `C:/base'
      # gives `C:/' and [`base'].
      #
      # Resolve relative paths from the working directory, like #expand_paths_raw.
      # Preserve `..' until lookup so the platform decides its meaning. On
      # Unix it refers to a symbolic link target's parent, unlike expand_path.
      def dir_path_parts(dir_path)
        components = path_components(dir_path)
        if File::ALT_SEPARATOR && components[0, 2] == ['', ''] && components.size >= 4
          # A UNC share is the root; walking from '/' would use the current
          # drive and lose the server/share portion of the path.
          ["//#{components[2]}/#{components[3]}/", components.drop(4)]
        elsif components.empty?
          # The path is a root directory itself, e.g. the directory of
          # `/review.log', and there is no component to walk below it.
          [File.expand_path(dir_path), []]
        elsif components.first == ''
          components.shift
          [File.expand_path(File::SEPARATOR), components]
        elsif File::ALT_SEPARATOR && components.first.match?(/\A[a-zA-Z]:\z/)
          [components.shift + File::SEPARATOR, components]
        else
          dir_path_parts(File.join(Dir.pwd, dir_path))
        end
      end

      # Normalize Windows file system separators before splitting. This is not
      # glob parsing: Dir.glob patterns use '/' and treat backslashes as escapes.
      def path_components(path)
        path = path.tr(File::ALT_SEPARATOR, File::SEPARATOR) if File::ALT_SEPARATOR
        path.split(File::SEPARATOR)
      end

      # On Windows, `/dir' without a drive starts from the root of the current
      # drive, as in #dir_path_parts.
      def rooted_path?(path)
        path.start_with?("/") || File.absolute_path?(path)
      end

      # The number of the leading directories of a path of the configuration:
      # the ones before its first wildcard and its first time format. A link
      # is followed there.
      def leading_dir_depth(configured, expanded, glob, cwd)
        written = normalized_path_parts(File.dirname(configured), cwd)[1]
        current = normalized_path_parts(File.dirname(expanded), cwd)[1]
        current.each_index.find { |index|
          written[index] != current[index] || (glob && WILDCARD_CHARS.match?(current[index]))
        } || current.size
      end

      # The root directory and the components of a path, like #dir_path_parts,
      # without `.' and empty components, so that `*.log', `./*.log' and
      # `dir//*.log' are counted in the same way as the paths which they find.
      def normalized_path_parts(path, cwd = current_dir)
        if Fluent.windows?
          root, components = dir_path_parts(path.valid_encoding? ? path : path.b)
        else
          # The supervisor starts a worker with -Eascii-8bit, so a configured path
          # and Dir.pwd can have different encodings. Use the bytes.
          path = path.b
          root, components = if path.start_with?("/")
                               dir_path_parts(path)
                             elsif cwd
                               dir_path_parts(File.join(cwd, path))
                             else
                               [".", path_components(path)]
                             end
        end
        [root, components.reject { |component| component == '.' || component.empty? }]
      end

      def symlink_in_descendant_path?(path, size)
        current, components = normalized_path_parts(path)
        depth = components.size - size
        components.each_with_index.any? { |component, index|
          current = File.join(current, component)
          index >= depth && File.lstat(current).symlink?
        }
      end

      def reject_symlinks(paths)
        refused = {}
        removed = {}
        unchecked = {}
        # A path comes once for each path of the configuration which finds it.
        paths.uniq.each { |path|
          # A path which can't be checked can become a link after this check, so
          # it is left out until a later refresh can check it.
          begin
            next unless symlink_in_descendant_path?(path, link_check_size(path))
          rescue Errno::ENOENT, Errno::ENOTDIR
            removed[path] = true
            next
          rescue SystemCallError => e
            unless @unchecked_paths.key?(path)
              log.warn "#{path} can't be checked for a symbolic link. It is excluded because follow_symlinks is false.", error: e.to_s
            end
            unchecked[path] = true
            next
          end

          warn_refused_link(path)
          refused[path] = true
        }
        # A watcher checks its path until it is stopped, also while it waits for
        # rotate_wait, so keep the paths that it has warned about. A path checked
        # now and found not to be a link is warned about again when it becomes one.
        checked = paths.to_h { |path| [path, true] }
        (@tails.keys + @tails_rotate_wait.keys.map(&:path)).each { |path|
          refused[path] = true if @refused_symlinks.key?(path) && !checked.key?(path)
        }
        @refused_symlinks = refused
        @unchecked_paths = unchecked
        # Keep the order, because with follow_inodes #expand_paths takes the
        # last path for an inode.
        paths.reject { |path| refused.key?(path) || removed.key?(path) || unchecked.key?(path) }
      end

      # Dir.pwd fails after the current directory is removed, but a relative
      # path like `../logs' still works from it.
      def current_dir
        Dir.pwd.b
      rescue SystemCallError
        nil
      end

      # The number of the components at the end of the path where a link is not followed.
      def link_check_size(path)
        @link_check_sizes.fetch(path) { normalized_path_parts(path)[1].size }
      end

      def warn_refused_link(path)
        return if @refused_symlinks.key?(path)

        log.warn "#{path} is a symbolic link, or is in a directory which is a symbolic link. It is excluded because follow_symlinks is false."
      end

      # A path which became a link is taken as removed, so that its watcher does
      # not take the inode of the file which the link points to.
      def stat_without_symlinks(path)
        if symlink_in_descendant_path?(path, link_check_size(path))
          # A refresh may not list the path again, for example with `**'.
          warn_refused_link(path)
          @refused_symlinks[path] = true
          return nil
        end

        # Warn again if the path becomes a link again.
        @refused_symlinks.delete(path)
        Fluent::FileWrapper.stat(path)
      end

      # A path can become a link after it was found, so it is checked here
      # again. A component can also change between this check and the open, so
      # the opened file is checked too.
      def open_without_symlinks(path)
        size = link_check_size(path)
        raise SymlinkRefusedError, path if symlink_in_descendant_path?(path, size)

        io = if defined?(File::NOFOLLOW) && !Fluent.windows?
               begin
                 File.open(path, File::RDONLY | File::NOFOLLOW)
               rescue *NOFOLLOW_ERRORS
                 raise SymlinkRefusedError, path
               end
             else
               Fluent::FileWrapper.open(path)
             end
        verified = false
        begin
          raise SymlinkRefusedError, path unless opened_without_symlinks?(io, path, size)
          verified = true
          io
        ensure
          io.close unless verified
        end
      end

      def opened_without_symlinks?(io, path, size)
        opened_path = path_of_opened_file(io)
        root, components = normalized_path_parts(path)
        depth = [components.size - size, 0].max
        leading_dir = real_leading_dir(root, components.first(depth)) if opened_path
        if leading_dir
          # The system gives the path of the file without links. So it must be
          # the path with only its leading directories resolved.
          expected = File.expand_path(File.join(leading_dir, *components.drop(depth)))
          # O_NOFOLLOW has checked the file itself, and the file may be renamed
          # by a rotation after the open. So compare only the directories.
          File.dirname(opened_path).b == File.dirname(expected).b
        else
          !symlink_in_descendant_path?(path, size) && same_file?(io, path)
        end
      end

      def real_leading_dir(root, components)
        File.realpath(File.join(root, *components))
      rescue Errno::ENOENT
        # File.realpath needs the current directory, which may be removed.
        nil
      end

      # FreeBSD gives EMLINK and NetBSD gives EFTYPE for a link with O_NOFOLLOW.
      NOFOLLOW_ERRORS = [Errno::ELOOP, Errno::EMLINK, Errno::EFTYPE].freeze

      def path_of_opened_file(io)
        File.readlink("/proc/self/fd/#{io.fileno}") if Fluent.linux?
      rescue SystemCallError
        nil
      end

      def same_file?(io, path)
        opened = io.stat
        named = File.lstat(path)
        # On Windows, dev of an opened file is always 0 with Ruby 4.0 or earlier.
        same_dev = opened.dev == named.dev || (Fluent.windows? && opened.dev == 0)
        same_dev && opened.ino == named.ino
      end
    end
  end
end
