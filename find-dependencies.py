import os
from glob import glob
from collections import defaultdict

all_deps = defaultdict(set)

for pom_path in glob('**/pom.xml', recursive=True):
    module_dir = os.path.dirname(pom_path)
    module_name = os.path.basename(module_dir)
    print(f"Processing module: {module_name}")
    os.system(f'cd "{module_dir}" && mvn dependency:list -DoutputFile=deps.txt -DincludeScope=runtime -DoutputAbsoluteArtifactFilename=false -B -q')
    deps_file = os.path.join(module_dir, 'deps.txt')
    if not os.path.exists(deps_file):
        continue
    with open(deps_file) as f:
        for line in f:
            line = line.strip()
            if line and ':' in line and not line.startswith(' '):
                parts = line.split(':')
                if len(parts) > 4 and not parts[0].startswith('org.apache.flink'):
                    group, artifact, version = parts[0], parts[1], parts[3]
                    all_deps[(group, artifact, version)].add(module_name)
    os.remove(deps_file)

with open("dependencies_report.md", "w") as out:
    out.write("| groupId | artifactId | version | modules |\n")
    out.write("|---------|------------|---------|---------|\n")
    for (group, artifact, version), mods in sorted(all_deps.items()):
        out.write(f"| {group} | {artifact} | {version} | {', '.join(sorted(mods))} |\n")


conflicts = defaultdict(lambda : defaultdict(set))
for (group, artifact, version), mods in all_deps.items():
    conflicts[(group, artifact)][version].update(mods)

with open("conflicting_dependencies.md", "w") as out:
    out.write("# Conflicting dependencies\n\n")
    for (group, artifact), version in conflicts.items():
        if len(version) > 1:
            out.write(f"**{group}:{artifact}**: {', '.join(version.keys())}\n")
            for v, mods in version.items():
                out.write(f"  - {v}: {', '.join(sorted(mods))}\n")
            out.write("\n")