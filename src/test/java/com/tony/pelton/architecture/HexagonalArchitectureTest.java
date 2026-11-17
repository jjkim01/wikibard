package com.tony.pelton.architecture;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

@AnalyzeClasses(packages = "com.tony.pelton", importOptions = ImportOption.DoNotIncludeTests.class)
class HexagonalArchitectureTest {

	@ArchTest
	static final ArchRule coreDependsOnlyOnJavaAndItself = classes()
			.that().resideInAPackage("com.tony.pelton.core..")
			.should().onlyDependOnClassesThat().resideInAnyPackage("com.tony.pelton.core..", "java..");

	@ArchTest
	static final ArchRule adaptersDoNotDependOnConfig = noClasses()
			.that().resideInAPackage("com.tony.pelton.adapter..")
			.should().dependOnClassesThat().resideInAPackage("com.tony.pelton.config..");

	@ArchTest
	static final ArchRule inboundAdaptersDoNotDependOnOutboundAdapters = noClasses()
			.that().resideInAPackage("com.tony.pelton.adapter.inbound..")
			.should().dependOnClassesThat().resideInAPackage("com.tony.pelton.adapter.outbound..");

	@ArchTest
	static final ArchRule outboundAdaptersDoNotDependOnInboundAdapters = noClasses()
			.that().resideInAPackage("com.tony.pelton.adapter.outbound..")
			.should().dependOnClassesThat().resideInAPackage("com.tony.pelton.adapter.inbound..");

	@ArchTest
	static final ArchRule inboundAdaptersCallCoreThroughInboundPorts = noClasses()
			.that().resideInAPackage("com.tony.pelton.adapter.inbound..")
			.should().dependOnClassesThat().resideInAPackage("com.tony.pelton.core.service..");

}
