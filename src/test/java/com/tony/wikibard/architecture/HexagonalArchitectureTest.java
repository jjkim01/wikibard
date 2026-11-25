package com.tony.wikibard.architecture;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

@AnalyzeClasses(packages = "com.tony.wikibard", importOptions = ImportOption.DoNotIncludeTests.class)
class HexagonalArchitectureTest {

	@ArchTest
	static final ArchRule coreDependsOnlyOnJavaAndItself = classes()
			.that().resideInAPackage("com.tony.wikibard.core..")
			.should().onlyDependOnClassesThat().resideInAnyPackage("com.tony.wikibard.core..", "java..");

	@ArchTest
	static final ArchRule adaptersDoNotDependOnConfig = noClasses()
			.that().resideInAPackage("com.tony.wikibard.adapter..")
			.should().dependOnClassesThat().resideInAPackage("com.tony.wikibard.config..");

	@ArchTest
	static final ArchRule inboundAdaptersDoNotDependOnOutboundAdapters = noClasses()
			.that().resideInAPackage("com.tony.wikibard.adapter.inbound..")
			.should().dependOnClassesThat().resideInAPackage("com.tony.wikibard.adapter.outbound..");

	@ArchTest
	static final ArchRule outboundAdaptersDoNotDependOnInboundAdapters = noClasses()
			.that().resideInAPackage("com.tony.wikibard.adapter.outbound..")
			.should().dependOnClassesThat().resideInAPackage("com.tony.wikibard.adapter.inbound..");

	@ArchTest
	static final ArchRule adaptersTalkToCoreOnlyThroughPorts = noClasses()
			.that().resideInAPackage("com.tony.wikibard.adapter..")
			.should().dependOnClassesThat().resideInAPackage("com.tony.wikibard.core.service..");

	@ArchTest
	static final ArchRule sharedAdapterCodeDependsOnNeitherInboundNorOutbound = noClasses()
			.that().resideInAPackage("com.tony.wikibard.adapter.shared..")
			.should().dependOnClassesThat().resideInAnyPackage(
					"com.tony.wikibard.adapter.inbound..", "com.tony.wikibard.adapter.outbound..");

	@ArchTest
	static final ArchRule outboundTechnologiesAreIndependent = slices()
			.matching("com.tony.wikibard.adapter.outbound.(*)..")
			.should().notDependOnEachOther();

	@ArchTest
	static final ArchRule inboundTechnologiesAreIndependent = slices()
			.matching("com.tony.wikibard.adapter.inbound.(*)..")
			.should().notDependOnEachOther();

}
